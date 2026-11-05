//! Lifecycle and receipt evidence through the same batches the live shim sends.
use super::*;
use crate::bridge::shim_v4::{AppliedLanding, Batch, Message, Step, WindowIngest};
use sha2::Digest;

#[path = "tests_late_proofs.rs"]
mod late_proofs;

fn key() -> String {
    owner().session_ref().unwrap()
}
fn proof_for(f: &Fixture, submission: &str) -> String {
    f.runner
        .store
        .read(&key(), |tx| tx.send::<SendRecord>(submission))
        .unwrap()
        .unwrap()
        .ordered
        .unwrap()
        .proof_id
}

async fn call(f: &Fixture, method: &str, params: Value) -> Value {
    let body = json!({"method":method,"params":params}).to_string();
    serde_json::from_str(
        &f.runner
            .dispatch(&owner(), body.as_bytes())
            .await
            .unwrap_or_else(|error| panic!("{method} refused: {error:?}")),
    )
    .unwrap()
}

async fn batch(f: &Fixture, messages: Vec<Value>, steps: Vec<Step>) {
    batch_impl(f, messages, steps, false).await;
}

async fn batch_impl(f: &Fixture, messages: Vec<Value>, steps: Vec<Step>, point_read: bool) {
    let session = f.runner.session(&key()).unwrap().unwrap();
    let messages = messages
        .into_iter()
        .map(|message| Message {
            live: false,
            point_read,
            mid: message["info"]["id"].as_str().unwrap().into(),
            digest: store::transcript::digest(&message),
            model_digest: None,
            edit: None,
            message,
            tags: vec![],
            tag_rendered: Some(false),
        })
        .collect();
    f.runner
        .batch(
            &key(),
            Batch {
                lineage: session.lineage,
                base: None,
                messages,
                steps,
                refusal: None,
                resync: None,
            },
        )
        .await
        .unwrap();
}

async fn chunked_message(
    f: &Fixture,
    bridge: &crate::bridge::Bridge,
    launch: &crate::bridge::Launch,
    message: Value,
    live: bool,
) -> Value {
    use base64::Engine as _;
    let raw = serde_json::to_vec(&message).unwrap();
    let hash = format!("{:x}", sha2::Sha256::digest(&raw));
    let upload = uuid::Uuid::new_v4().to_string();
    let mid = message["info"]["id"].as_str().unwrap();
    let mut offset = 0;
    for bytes in raw.chunks(256 * 1024) {
        let mut chunk = super::step_cost_wiring::envelope(4);
        chunk["upload_id"] = json!(upload);
        chunk["mid"] = json!(mid);
        chunk["offset"] = json!(offset);
        chunk["data"] = json!(base64::engine::general_purpose::STANDARD.encode(bytes));
        offset += bytes.len();
        chunk["final"] = json!(offset == raw.len());
        chunk["sha256"] = json!(hash);
        let (_, reply) = super::step_cost_wiring::post(
            &bridge.url,
            &launch.token,
            crate::bridge::shim_v4::CHUNK,
            &chunk.to_string(),
        )
        .await;
        assert_eq!(reply["accepted"], true, "{reply}");
    }
    let mut request = super::step_cost_wiring::envelope(4);
    request["lineage"] = json!(f.runner.session(&key()).unwrap().unwrap().lineage);
    request["messages"] =
        json!([{"mid":mid,"live":live,"upload_id":upload,"digest":hash,"tags":[]}]);
    request["steps"] = json!([]);
    let (_, reply) = super::step_cost_wiring::post(
        &bridge.url,
        &launch.token,
        crate::bridge::shim_v4::BATCH,
        &request.to_string(),
    )
    .await;
    assert_eq!(reply["accepted"], true, "{reply}");
    reply
}

fn tool_message(parent: &str, complete: bool) -> Value {
    let mut message = json!({"info":{"id":"tool-step","role":"assistant","parentID":parent,"time":{"created":5}},"parts":[{"id":"tool-part","type":"tool","tool":"read","callID":"call","state":{"status":"running","input":{}}}]});
    if complete {
        message["info"]["time"]["completed"] = json!(6);
        message["info"]["finish"] = json!("tool-calls");
        message["parts"][0]["state"]["status"] = json!("completed");
        message["parts"][0]["state"]["output"] = json!("tool output");
    }
    message
}

async fn active(f: &Fixture) -> (Value, String) {
    let reply = call(f, "session.send", send("hello", "first")).await;
    let parent = f.host.session(|s| {
        serde_json::from_str::<Value>(&s.rows[0]).unwrap()["info"]["id"]
            .as_str()
            .unwrap()
            .to_owned()
    });
    (reply, parent)
}

#[tokio::test]
async fn run_whose_last_message_arrives_by_event_completes() {
    let f = fixture();
    let (started, _) = active(&f).await;
    f.host.answer(&f.host.only(), "final event bytes", None);
    let mut final_message: Value = f
        .host
        .session(|s| serde_json::from_str(s.rows.last().unwrap()).unwrap());
    // The completion event can precede the final part event; a direct read of the
    // host message supplies the complete answer without another model transform.
    final_message["parts"] = json!([]);
    f.host.point_reads.store(0, Ordering::SeqCst);
    batch_impl(&f, vec![final_message.clone()], vec![], true).await;
    assert_eq!(f.host.point_reads.load(Ordering::SeqCst), 1);
    batch_impl(&f, vec![final_message], vec![], true).await;
    assert_eq!(
        f.host.point_reads.load(Ordering::SeqCst),
        1,
        "a replay reread an already-frozen answer"
    );
    let result = call(&f, "run.result", json!({"run_id":started["run_id"]})).await;
    assert_eq!(result["state"], "completed", "{result}");
    assert!(result.to_string().contains("final event bytes"), "{result}");
}

#[tokio::test]
async fn tool_result_landing_confirmed_by_next_batch() {
    let f = fixture();
    let (_, parent) = active(&f).await;
    let digest = format!("{:x}", sha2::Sha256::digest(b"image"));
    let upload = call(
        &f,
        "session.upload_begin",
        json!({"mime":"image/png","bytes":5,"sha256":digest}),
    )
    .await;
    let upload_id = upload["upload_id"].as_str().unwrap();
    call(
        &f,
        "session.upload_append",
        json!({"upload_id":upload_id,"offset":0,"data":"aW1hZ2U="}),
    )
    .await;
    call(&f, "session.upload_commit", json!({"upload_id":upload_id})).await;
    batch(
        &f,
        vec![],
        vec![Step {
            live: Some(tool_message(&parent, false)),
            ..Default::default()
        }],
    )
    .await;
    let pending = call(
        &f,
        "session.send",
        json!({"send_id":"reminder","prompt":"keep §77§ exactly\n\n🦀","delivery":["tool_result"],"content":[{"type":"upload","upload_id":upload_id}]}),
    )
    .await;
    let submission = pending["submission_id"].as_str().unwrap().to_owned();
    let id = proof_for(&f, &submission);
    let state = f.runner.open(&key()).await.unwrap();
    let landing = &state.fields["pending_landings"][0];
    assert_eq!(landing["id"], id);
    assert_eq!(
        landing["file_message"]["parts"][0]["url"],
        "data:image/png;base64,aW1hZ2U="
    );
    batch(
        &f,
        vec![],
        vec![Step {
            staged: vec![id.clone()],
            ..Default::default()
        }],
    )
    .await;
    assert_eq!(
        call(&f, "send.status", json!({"send_id":"reminder"})).await["state"],
        "pending"
    );
    batch(&f, vec![tool_message(&parent, true)], vec![]).await;
    assert_eq!(
        call(&f, "send.status", json!({"send_id":"reminder"})).await["state"],
        "pending"
    );
    let evidence = || Step {
        included_through_mid: Some("tool-step".into()),
        landings: vec![AppliedLanding {
            id: id.clone(),
            slot: landing["slot"].as_str().unwrap().into(),
            mid: "tool-step".into(),
            part: 0,
            call_key: "tool-part".into(),
            rendered_sha256: format!(
                "{:x}",
                sha2::Sha256::digest("\n\nkeep §77§ exactly\n\n🦀".as_bytes())
            ),
            tag: None,
        }],
        ..Default::default()
    };
    batch(&f, vec![], vec![evidence()]).await;
    let delivered = call(&f, "send.status", json!({"send_id":"reminder"})).await;
    assert_eq!(
        delivered["delivered"],
        json!({"as":"step","ref":"tool-part"})
    );
    batch(&f, vec![], vec![evidence()]).await;
    let lineage = f.runner.session(&key()).unwrap().unwrap().lineage;
    let entries = f
        .runner
        .store
        .snapshot(&key(), |tx| tx.entry_catalog(&lineage))
        .unwrap();
    assert_eq!(entries.end, 4, "a replay appended another reminder");
    let media = call(
        &f,
        "session.media_read",
        json!({"sha256":digest,"offset":0,"length":5}),
    )
    .await;
    assert_eq!(
        media,
        json!({"size":5,"mime":"image/png","data":"aW1hZ2U="})
    );
}

#[tokio::test]
async fn mismatched_landing_digest_is_outcome_unknown_with_a_named_reason() {
    let f = fixture();
    let (_, parent) = active(&f).await;
    batch(
        &f,
        vec![],
        vec![Step {
            live: Some(tool_message(&parent, false)),
            ..Default::default()
        }],
    )
    .await;
    let pending = call(
        &f,
        "session.send",
        json!({"send_id":"bad-proof","prompt":"exact template bytes","delivery":["tool_result"]}),
    )
    .await;
    let submission = pending["submission_id"].as_str().unwrap().to_owned();
    let id = proof_for(&f, &submission);
    let state = f.runner.open(&key()).await.unwrap();
    let slot = state.fields["pending_landings"][0]["slot"]
        .as_str()
        .unwrap()
        .to_owned();
    batch(
        &f,
        vec![tool_message(&parent, true)],
        vec![Step {
            landings: vec![AppliedLanding {
                id: id.clone(),
                slot,
                mid: "tool-step".into(),
                part: 0,
                call_key: "tool-part".into(),
                tag: None,
                rendered_sha256: "0".repeat(64),
            }],
            ..Default::default()
        }],
    )
    .await;
    let reply = call(&f, "send.status", json!({"send_id":"bad-proof"})).await;
    assert_eq!(
        reply["delivered"]["as"], "unknown",
        "a bad digest became delivered: {reply}"
    );
    let stored: SendRecord = f
        .runner
        .store
        .read(&key(), |tx| tx.send(&submission))
        .unwrap()
        .unwrap();
    let error = stored
        .ordered
        .as_ref()
        .unwrap()
        .proof_error
        .as_ref()
        .unwrap();
    assert_eq!(error["reason"], "landing_digest_mismatch");
    assert_eq!(error["actual"], "0".repeat(64));
    assert_eq!(
        error["expected"],
        format!("{:x}", sha2::Sha256::digest(b"\n\nexact template bytes"))
    );
    assert!(stored.ordered.as_ref().unwrap().tool_result.is_none());
    let lineage = f.runner.session(&key()).unwrap().unwrap().lineage;
    assert_eq!(
        f.runner
            .store
            .snapshot(&key(), |tx| tx.entry_catalog(&lineage))
            .unwrap()
            .end,
        3
    );
}

#[tokio::test]
async fn ordered_steer_confirmation_uses_the_staged_batch_evidence() {
    let f = fixture();
    active(&f).await;
    let pending = call(
        &f,
        "session.send",
        json!({"send_id":"steer","prompt":"native reminder","delivery":["steer"]}),
    )
    .await;
    let submission = pending["submission_id"].as_str().unwrap().to_owned();
    let id = proof_for(&f, &submission);
    assert_eq!(
        f.host.session(|s| s.rows.len()),
        1,
        "native POST preceded staging"
    );
    let state = f.runner.open(&key()).await.unwrap();
    let mid = state.fields["pending_steers"][0]["mid"]
        .as_str()
        .unwrap()
        .to_owned();
    batch(
        &f,
        vec![],
        vec![Step {
            staged: vec![id.clone()],
            ..Default::default()
        }],
    )
    .await;
    assert_eq!(
        f.host.session(|s| s.rows.len()),
        2,
        "stage acknowledgement did not release POST"
    );
    assert_eq!(
        call(&f, "send.status", json!({"send_id":"steer"})).await["state"],
        "pending"
    );
    let row = f
        .host
        .session(|s| serde_json::from_str(s.rows.last().unwrap()).unwrap());
    batch(
        &f,
        vec![row],
        vec![Step {
            included_through_mid: Some(mid.clone()),
            steers: vec![id],
            ..Default::default()
        }],
    )
    .await;
    assert_eq!(
        call(&f, "send.status", json!({"send_id":"steer"})).await["delivered"],
        json!({"as":"step","ref":mid})
    );
}

async fn steady_batch_cost() -> (usize, usize, usize) {
    let f = fixture();
    let (_, parent) = active(&f).await;
    let session = f.runner.session(&key()).unwrap().unwrap();
    let raw: Vec<_> = (0..20_000).map(|index| json!({"info":{"id":format!("old-{index:05}"),"role":"user"},"parts":[{"id":format!("text-{index}"),"type":"text","text":"old bytes"}]}).to_string()).collect();
    f.runner
        .store
        .write(&key(), |tx| {
            let inputs: Vec<_> = raw
                .iter()
                .map(|raw| store::window::WindowInput {
                    entry: store::transcript::NewEntry {
                        raw,
                        written_at: 1,
                        run_id: None,
                        delivered_as: None,
                        tag_rendered: false,
                    },
                    tags: &[],
                })
                .collect();
            tx.ingest_window(&session, &inputs, None)?;
            Ok(())
        })
        .unwrap();
    store::entries::take_visits();
    f.host.history_reads.store(0, Ordering::SeqCst);
    f.host.point_reads.store(0, Ordering::SeqCst);
    let new: Vec<_> = (0..2).map(|index| json!({"info":{"id":format!("new-{index}"),"role":"assistant","parentID":parent,"time":{"created":2,"completed":3}},"parts":[{"id":format!("new-text-{index}"),"type":"text","text":"new bytes"}]})).collect();
    batch(
        &f,
        new,
        vec![Step {
            included_through_mid: Some("new-1".into()),
            ..Default::default()
        }],
    )
    .await;
    let cost = store::entries::take_visits();
    assert_eq!(cost.written_rows, 2);
    (
        cost.body_rows,
        f.host.history_reads.load(Ordering::SeqCst),
        f.host.point_reads.load(Ordering::SeqCst),
    )
}

#[tokio::test]
async fn steady_step_reads_only_new_entries() {
    let (rows, lists, points) = steady_batch_cost().await;
    assert!(rows <= 6, "a two-message batch read {rows} entry bodies");
    assert_eq!(lists, 0);
    assert!(points <= 1, "a steady batch made {points} point reads");
}

#[tokio::test]
async fn codec_decodes_each_entry_once_at_ingest() {
    let f = fixture();
    let (started, parent) = active(&f).await;
    let messages: Vec<_> = (0..2)
        .map(|index| json!({"info":{"id":format!("codec-{index}"),"role":"assistant","parentID":parent,"time":{"created":2,"completed":3}},"parts":[{"id":format!("codec-text-{index}"),"type":"text","text":"frozen bytes"}]}))
        .collect();
    store::entry_codec::take_decodes();
    batch(&f, messages.clone(), vec![]).await;
    assert_eq!(store::entry_codec::take_decodes(), 2, "first batch");
    batch(&f, messages, vec![]).await;
    assert_eq!(store::entry_codec::take_decodes(), 2, "replayed batch");
    batch(&f, vec![], vec![]).await;
    assert_eq!(store::entry_codec::take_decodes(), 0, "empty batch");

    for media in ["inline", "descriptors", "blocks"] {
        let page = call(&f, "session.read", json!({"from_ordinal":0,"media":media})).await;
        assert!(
            page["messages"]
                .as_array()
                .unwrap()
                .iter()
                .any(|entry| entry["mid"] == "codec-1"),
            "{page}"
        );
    }
    call(&f, "run.status", json!({"run_id":started["run_id"]})).await;
    call(&f, "run.result", json!({"run_id":started["run_id"]})).await;
    assert_eq!(
        store::entry_codec::take_decodes(),
        0,
        "reads must use stored facts, not decode entries again"
    );
}

#[tokio::test]
async fn native_steer_retract_before_staging_never_posts() {
    let f = fixture();
    active(&f).await;
    let pending = call(
        &f,
        "session.send",
        json!({"send_id":"retract","prompt":"withdraw me","delivery":["steer"]}),
    )
    .await;
    let submission = pending["submission_id"].as_str().unwrap().to_owned();
    let id = proof_for(&f, &submission);
    assert_eq!(
        call(&f, "session.retract", json!({"submission_id":submission})).await,
        "retracted"
    );
    batch(
        &f,
        vec![],
        vec![Step {
            staged: vec![id],
            ..Default::default()
        }],
    )
    .await;
    assert_eq!(f.host.session(|s| s.rows.len()), 1);
}

#[tokio::test]
async fn native_steer_retract_after_post_waits_for_the_hidden_view_ack() {
    let f = fixture();
    active(&f).await;
    let pending = call(
        &f,
        "session.send",
        json!({"send_id":"retract","prompt":"withdraw me","delivery":["steer"]}),
    )
    .await;
    let submission = pending["submission_id"].as_str().unwrap().to_owned();
    let id = proof_for(&f, &submission);
    let state = f.runner.open(&key()).await.unwrap();
    let mid = state.fields["pending_steers"][0]["mid"]
        .as_str()
        .unwrap()
        .to_owned();
    batch(
        &f,
        vec![],
        vec![Step {
            staged: vec![id.clone()],
            ..Default::default()
        }],
    )
    .await;
    assert_eq!(f.host.session(|s| s.rows.len()), 2);
    let mut changes = f.runner.store.changes(&key());
    let withdrawing = call(&f, "session.retract", json!({"submission_id":submission}));
    tokio::pin!(withdrawing);
    tokio::select! {
        _ = changes.changed() => {},
        reply = &mut withdrawing => panic!("withdrawal answered before the shim acknowledged: {reply}"),
    }
    let state = f.runner.open(&key()).await.unwrap();
    assert!(state.fields["view"]["edits"]
        .as_array()
        .unwrap()
        .iter()
        .any(|edit| edit["op"] == "remove_message" && edit["mid"] == mid));
    batch(
        &f,
        vec![],
        vec![Step {
            withdrawn: vec![id.clone()],
            ..Default::default()
        }],
    )
    .await;
    assert_eq!(withdrawing.await, "retracted");
    let record: SendRecord = f
        .runner
        .store
        .read(&key(), |tx| tx.send(&submission))
        .unwrap()
        .unwrap();
    assert_eq!(record.state, SendState::Retracted);
    assert!(f
        .runner
        .store
        .read(&key(), |tx| tx.crash_edits())
        .unwrap()
        .iter()
        .any(|edit| edit.mid == mid && edit.part_key == "*"));
    assert_eq!(
        f.host.session(|s| s.rows.len()),
        2,
        "withdrawal rewrote native history"
    );
    assert!(!call(&f, "session.read", json!({}))
        .await
        .to_string()
        .contains("withdraw me"));
}

#[tokio::test]
async fn native_steer_retract_racing_render_reports_the_persisted_delivery() {
    let f = fixture();
    active(&f).await;
    let pending = call(
        &f,
        "session.send",
        json!({"send_id":"race","prompt":"keep this exact text","delivery":["steer"]}),
    )
    .await;
    let submission = pending["submission_id"].as_str().unwrap().to_owned();
    let id = proof_for(&f, &submission);
    let state = f.runner.open(&key()).await.unwrap();
    let mid = state.fields["pending_steers"][0]["mid"]
        .as_str()
        .unwrap()
        .to_owned();
    batch(
        &f,
        vec![],
        vec![Step {
            staged: vec![id.clone()],
            ..Default::default()
        }],
    )
    .await;
    let row = f
        .host
        .session(|s| serde_json::from_str(s.rows.last().unwrap()).unwrap());
    let mut changes = f.runner.store.changes(&key());
    let withdrawing = call(&f, "session.retract", json!({"submission_id":submission}));
    tokio::pin!(withdrawing);
    tokio::select! {
        _ = changes.changed() => {},
        reply = &mut withdrawing => panic!("withdrawal answered without resolving the race: {reply}"),
    }
    // The shim's durable input record wins even if a withdrawal hint was already
    // pushed. The native body is still part of the model's history.
    batch(
        &f,
        vec![row],
        vec![Step {
            included_through_mid: Some(mid.clone()),
            steers: vec![id],
            ..Default::default()
        }],
    )
    .await;
    assert_eq!(withdrawing.await, "already_started");
    assert_eq!(
        call(&f, "send.status", json!({"send_id":"race"})).await["delivered"],
        json!({"as":"step","ref":mid})
    );
    assert!(!f
        .runner
        .store
        .read(&key(), |tx| tx.crash_edits())
        .unwrap()
        .iter()
        .any(|edit| edit.mid == mid));
}

#[tokio::test]
async fn native_steer_crash_after_post_does_not_post_again_or_guess_a_step_receipt() {
    let mut f = fixture();
    active(&f).await;
    let pending = call(
        &f,
        "session.send",
        json!({"send_id":"crash","prompt":"survive restart","delivery":["steer"]}),
    )
    .await;
    let submission = pending["submission_id"].as_str().unwrap().to_owned();
    let id = proof_for(&f, &submission);
    let state = f.runner.open(&key()).await.unwrap();
    let mid = state.fields["pending_steers"][0]["mid"]
        .as_str()
        .unwrap()
        .to_owned();
    batch(
        &f,
        vec![],
        vec![Step {
            staged: vec![id.clone()],
            ..Default::default()
        }],
    )
    .await;
    f.restart();
    assert_eq!(
        call(&f, "send.status", json!({"send_id":"crash"})).await["state"],
        "pending"
    );
    let row = f
        .host
        .session(|s| serde_json::from_str(s.rows.last().unwrap()).unwrap());
    batch(
        &f,
        vec![row],
        vec![Step {
            included_through_mid: Some(mid.clone()),
            steers: vec![id],
            ..Default::default()
        }],
    )
    .await;
    assert_eq!(
        call(&f, "send.status", json!({"send_id":"crash"})).await["delivered"],
        json!({"as":"step","ref":mid})
    );
    assert_eq!(f.host.session(|s| s.rows.len()), 2);
}

#[derive(Debug, PartialEq, Eq)]
struct Work {
    rows_read: usize,
    bytes_read: usize,
    rows_written: usize,
    bytes_written: usize,
    records: store::records::Cost,
}

/// What [`history_work`] measures once the history is seeded.
#[derive(Clone, Copy)]
enum Measured {
    /// A model step's batch of two finished messages.
    Batch,
    /// A steer sent to the session while its run is active.
    Steer,
}

/// Seed the complete pre-step history before taking counters. Completed runs,
/// delivered sends, a long active run, and opaque call cursors all grow together.
async fn history_work(size: usize) -> Work {
    history_work_on(size, Measured::Batch).await
}

async fn history_work_on(size: usize, measured: Measured) -> Work {
    use cortexkit_role_llm_runner::tool_calls::RunToolCall;
    let f = fixture();
    let (reply, _) = active(&f).await;
    let active_id = reply["run_id"].as_str().unwrap().to_owned();
    let session = f.runner.session(&key()).unwrap().unwrap();
    let template: RunRecord = f
        .runner
        .store
        .read(&key(), |tx| tx.run(&active_id))
        .unwrap()
        .unwrap();
    let sent: SendRecord = f
        .runner
        .store
        .read(&key(), |tx| Ok(tx.sends::<SendRecord>()?.remove(0)))
        .unwrap();
    let first: Value = f
        .host
        .session(|host| serde_json::from_str(&host.rows[0]).unwrap());
    let native = first["info"]["sessionID"].as_str().unwrap();
    let mut raw = Vec::new();
    let mut owners = Vec::new();
    fn push(raw: &mut Vec<String>, owners: &mut Vec<String>, message: Value, owner: &str) -> u64 {
        let ordinal = raw.len() as u64;
        raw.push(message.to_string());
        owners.push(owner.into());
        ordinal
    }
    fn answer(mid: &str, parent: &str, call: &str, terminal: bool) -> Value {
        json!({"info":{"id":mid,"role":"assistant","parentID":parent,"providerID":"test","modelID":"model","finish":if terminal {"stop"} else {"tool-calls"},"time":{"created":10,"completed":11}},"parts":[{"id":format!("part-{call}"),"type":"tool","tool":"read","callID":call,"metadata":{"providerExecuted":terminal},"state":{"status":"completed","input":{},"output":"result"}}]})
    }
    let mut old = Vec::new();
    for index in 0..size / 4 {
        let id = format!("old-run-{index:05}");
        let user = format!("old-user-{index:05}");
        let mid = format!("old-answer-{index:05}");
        let call = format!("old-call-{index:05}");
        push(
            &mut raw,
            &mut owners,
            json!({"info":{"id":user,"role":"user","sessionID":native},"parts":[{"id":format!("text-{user}"),"type":"text","text":"hello"}]}),
            &id,
        );
        let ordinal = push(&mut raw, &mut owners, answer(&mid, &user, &call, true), &id);
        old.push((id, user, mid, call, ordinal));
    }
    let mut parent = first["info"]["id"].as_str().unwrap().to_owned();
    push(&mut raw, &mut owners, first.clone(), &active_id);
    let mut ongoing = Vec::new();
    // A model step's batch is measured against an active run that grows with the
    // history too. A steer joins the active run and loads it whole, so it is measured
    // against a run of a few steps, and only the earlier runs and sends grow.
    let steps = match measured {
        Measured::Batch => size / 4 - 1,
        Measured::Steer => 3,
    };
    for index in 0..steps {
        parent = format!("active-steer-{index:05}");
        let send = format!("active-send-{index:05}");
        let mid = format!("active-answer-{index:05}");
        let call = format!("active-call-{index:05}");
        push(
            &mut raw,
            &mut owners,
            json!({"info":{"id":parent,"role":"user","sessionID":native},"parts":[{"id":format!("text-{parent}"),"type":"text","text":"hello"}]}),
            &active_id,
        );
        let ordinal = push(
            &mut raw,
            &mut owners,
            answer(&mid, &parent, &call, false),
            &active_id,
        );
        ongoing.push((send, parent.clone(), mid, call, ordinal));
    }
    let ordinal = push(
        &mut raw,
        &mut owners,
        answer("active-last", &parent, "active-last-call", false),
        &active_id,
    );
    ongoing.push((
        String::new(),
        parent.clone(),
        "active-last".into(),
        "active-last-call".into(),
        ordinal,
    ));
    if matches!(measured, Measured::Batch) {
        assert_eq!(raw.len(), size);
    }
    f.store.with_conn(|conn| {
        for table in ["harness_runner_entry_media","harness_runner_entry_part","harness_runner_entry_fact","harness_runner_entry","harness_runner_window_tag","harness_runner_message_index","harness_runner_run_summary"] { conn.execute(&format!("DELETE FROM {table} WHERE session_ref=?1"),[key()])?; }
        conn.execute("UPDATE harness_runner_lineage SET entry_count=0,host_count=0,last_mid=NULL,last_assistant_ordinal=NULL,latest_attributed_run=NULL,tagged_through=NULL,projection_through=NULL WHERE session_ref=?1",[key()])?;
        Ok(())
    }).unwrap();
    f.runner
        .store
        .write(&key(), |tx| {
            let inputs: Vec<_> = raw
                .iter()
                .zip(&owners)
                .map(|(raw, owner)| store::window::WindowInput {
                    entry: store::transcript::NewEntry {
                        raw,
                        written_at: 1,
                        run_id: Some(owner),
                        delivered_as: None,
                        tag_rendered: false,
                    },
                    tags: &[],
                })
                .collect();
            tx.ingest_window(&session, &inputs, None)?;
            for (id, user, _, call, ordinal) in &old {
                let mut run = template.clone();
                run.run_id = id.clone();
                run.send_id = format!("send-{id}");
                run.state = "completed".into();
                run.start_message = Some(user.clone());
                run.started_at = Some(1);
                run.ended_at = Some(2);
                run.calls = vec![
                    RunToolCall::new(call, "read", json!({}), "succeeded", *ordinal)
                        .with_position(0),
                ];
                tx.put_run(id, &run)?;
                let mut send = sent.clone();
                send.send_id = run.send_id.clone();
                send.run_id = id.clone();
                send.delivery_id = format!("delivery-{id}");
                send.delivered = Some(Delivered::new("run_start").with_ref(user));
                tx.put_send(&send.send_id, &send)?;
                tx.bind_mid_owner(user, id, None)?;
            }
            for (id, user, mid, call, ordinal) in &ongoing {
                let record = RunToolCall::new(call, "read", json!({}), "succeeded", *ordinal)
                    .with_position(0);
                tx.upsert_call(&active_id, mid, &record)?;
                if !id.is_empty() {
                    let mut send = sent.clone();
                    send.send_id = id.clone();
                    send.run_id = active_id.clone();
                    send.delivery_id = format!("delivery-{id}");
                    send.delivery = "steer".into();
                    send.delivered = Some(Delivered::new("step").with_ref(user));
                    send.first = false;
                    tx.put_send(id, &send)?;
                    tx.join_run(&active_id, id)?;
                    tx.bind_mid_owner(user, &active_id, None)?;
                }
            }
            let (_, mut state) = tx.transport()?;
            state["last_user_mid"] = json!(parent);
            state["last_user_run"] = json!(active_id);
            tx.put_transport(&state)?;
            Ok(())
        })
        .unwrap();
    f.store.with_conn(|conn| {
        for (index,_) in ongoing.iter().enumerate() { conn.execute("INSERT INTO harness_runner_call_cursor(session_ref,run_id,cursor,offset) VALUES (?1,?2,?3,?4)",rusqlite::params![key(),active_id,format!("cursor-{index}"),index+1])?; }
        Ok(())
    }).unwrap();
    store::entries::take_visits();
    store::records::take_cost();
    match measured {
        Measured::Batch => {
            batch(
                &f,
                (0..2)
                    .map(|index| {
                        answer(
                            &format!("delta-{index}"),
                            &parent,
                            &format!("delta-call-{index}"),
                            false,
                        )
                    })
                    .collect(),
                vec![Step {
                    included_through_mid: Some("delta-1".into()),
                    ..Default::default()
                }],
            )
            .await;
        }
        Measured::Steer => {
            let mut request = send("steer the active run", "measured-steer");
            request["delivery"] = json!("steer");
            let reply = f.call(&owner(), "session.send", request).await.unwrap();
            assert!(reply.get("error").is_none(), "{reply}");
        }
    }
    let entries = store::entries::take_visits();
    Work {
        rows_read: entries.body_rows,
        bytes_read: entries.body_bytes,
        rows_written: entries.written_rows,
        bytes_written: entries.written_bytes,
        records: store::records::take_cost(),
    }
}

/// A steer sent while a run is active decodes no more records with 20 times the earlier
/// runs and sends: finding the run to join reads the runs in progress and the sends
/// still waiting, never every run or send the session ever had. The joined run is
/// loaded whole, so its own calls and steers are read, but no earlier run's. The work
/// the steer starts in the background (its notice, its turn event) can run while the
/// counters are open, so run and call counts may differ by a few between the sizes;
/// reading every earlier run would add thousands.
#[tokio::test]
async fn a_steer_decodes_no_earlier_runs_or_sends() {
    let small = history_work_on(1_000, Measured::Steer).await;
    let large = history_work_on(20_000, Measured::Steer).await;
    eprintln!("steer at N=1000: {small:?}; N=20000: {large:?}");
    assert_eq!(
        small.records.decoded[0], large.records.decoded[0],
        "a steer decoded earlier sends"
    );
    for (kind, name) in [(1, "runs"), (2, "calls")] {
        assert!(
            large.records.decoded[kind] <= small.records.decoded[kind] + 10,
            "a steer decoded earlier {name}: {small:?} against {large:?}"
        );
    }
}

#[tokio::test]
async fn stepped_record_work_is_independent_of_prior_history() {
    let small = history_work(1_000).await;
    let large = history_work(20_000).await;
    eprintln!("delta=2 at N=1000: {small:?}; N=20000: {large:?}");
    assert_eq!(
        small, large,
        "a model step revisited earlier runs, sends, or calls"
    );
    assert!(
        large.rows_read <= 6,
        "old entry bodies were read: {large:?}"
    );
    assert!(
        large.records.decoded[0] <= 4
            && large.records.decoded[1] <= 16
            && large.records.decoded[2] <= 4,
        "old records were decoded: {large:?}"
    );
    assert_eq!(
        large.records.encoded[2], 2,
        "finished messages rewrote prior calls"
    );
    assert_eq!(
        large.records.written[2], 2,
        "finished messages rewrote prior calls"
    );
}

async fn stable_view_work(bytes: usize) -> (store::records::Cost, store::records::Cost) {
    let f = fixture();
    let (_, parent) = active(&f).await;
    let lineage = f.runner.session(&key()).unwrap().unwrap().lineage;
    let view = json!({"view_version":1,"edits":[{"op":"replace","from":0,"to":1,"messages":[{"info":{"id":"summary","role":"user"},"parts":[{"type":"text","text":"v".repeat(bytes)}]}]}]});
    let after = f
        .runner
        .store
        .write(&key(), |tx| {
            tx.put_view(&lineage, &view)?;
            Ok(tx.transport()?.0)
        })
        .unwrap();
    store::records::take_cost();
    batch(&f,vec![json!({"info":{"id":"after-view","role":"assistant","parentID":parent,"time":{"created":5,"completed":6}},"parts":[{"id":"answer","type":"text","text":"new"}]})],vec![Step {included_through_mid:Some("after-view".into()),..Default::default()}]).await;
    let ingest = store::records::take_cost();
    let watch = f.runner.watch(&key(), after).await.unwrap();
    let pushed = store::records::take_cost();
    assert!(
        !watch.fields.contains_key("view"),
        "watch repeated an unchanged view"
    );
    let retained = f
        .runner
        .store
        .snapshot(&key(), |tx| tx.stored_view(&lineage))
        .unwrap()
        .unwrap();
    assert_eq!(
        retained["edits"][0]["messages"][0]["parts"][0]["text"]
            .as_str()
            .unwrap()
            .len(),
        bytes,
        "the guard did not seed the real view row"
    );
    (ingest, pushed)
}

#[tokio::test]
async fn batch_never_decodes_or_encodes_the_current_view() {
    let (small, _) = stable_view_work(8).await;
    let (large, _) = stable_view_work(2 * 1024 * 1024).await;
    assert_eq!(small, large, "batch work grew with an unchanged view");
    assert_eq!((large.view_decoded_bytes, large.view_encoded_bytes), (0, 0));
}

#[tokio::test]
async fn watch_never_resends_an_unchanged_view() {
    let (_, small) = stable_view_work(8).await;
    let (_, large) = stable_view_work(2 * 1024 * 1024).await;
    assert_eq!(small, large, "watch work grew with an unchanged view");
    assert_eq!((large.view_decoded_bytes, large.view_encoded_bytes), (0, 0));
}

#[tokio::test]
async fn an_idle_ordered_send_is_offered_when_the_next_owner_input_lands() {
    let f = fixture();
    let (_, _) = active(&f).await;
    f.host.answer(&f.host.only(), "first answer", None);
    let final_message = f
        .host
        .session(|session| serde_json::from_str(session.rows.last().unwrap()).unwrap());
    batch(&f, vec![final_message], vec![]).await;
    let waiting = call(&f, "session.send", json!({"send_id":"waiting", "prompt":"queued reminder", "delivery":["tool_result","turn_system","steer"]})).await;
    assert_eq!(waiting["state"], "pending", "{waiting}");
    let next = call(&f, "session.send", send("next owner input", "next")).await;
    assert_eq!(next["state"], "pending", "{next}");
    let state = f.runner.open(&key()).await.unwrap();
    let offers = state.fields["pending_steers"].as_array().unwrap();
    assert_eq!(
        offers.len(),
        1,
        "the landed input did not promote the older queued send: {state:?}"
    );
    let id = offers[0]["id"].as_str().unwrap().to_owned();
    let mid = offers[0]["mid"].as_str().unwrap().to_owned();
    let input = f
        .host
        .session(|session| serde_json::from_str(session.rows.last().unwrap()).unwrap());
    batch(
        &f,
        vec![input],
        vec![Step {
            staged: vec![id.clone()],
            ..Default::default()
        }],
    )
    .await;
    let steer = f.host.session(|session| {
        session
            .rows
            .iter()
            .map(|raw| serde_json::from_str::<Value>(raw).unwrap())
            .find(|message| message["info"]["id"] == mid)
            .unwrap()
    });
    batch(
        &f,
        vec![steer],
        vec![Step {
            included_through_mid: Some(mid.clone()),
            steers: vec![id],
            ..Default::default()
        }],
    )
    .await;
    let next = call(&f, "send.status", json!({"send_id":"next"})).await;
    let delivered = call(&f, "send.status", json!({"send_id":"waiting"})).await;
    assert_eq!(delivered["run_id"], next["run_id"]);
    assert_eq!(delivered["delivered"], json!({"as":"step","ref":mid}));
    let page = call(&f, "session.read", json!({})).await;
    let reminders: Vec<_> = page["messages"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|entry| {
            entry["message"]["parts"]
                .as_array()
                .unwrap()
                .iter()
                .any(|part| part["text"] == "queued reminder")
        })
        .collect();
    assert_eq!(reminders.len(), 1);
    assert_eq!(reminders[0]["delivered_as"]["mode"], "steer");
}

#[tokio::test]
async fn queued_steer_staging_precedes_the_next_owner_input() {
    let f = fixture();
    active(&f).await;
    f.host.answer(&f.host.only(), "first answer", None);
    let answer = f
        .host
        .session(|session| serde_json::from_str(session.rows.last().unwrap()).unwrap());
    batch(&f, vec![answer], vec![]).await;
    call(&f, "session.send", json!({"send_id":"waiting","prompt":"queued reminder","delivery":["tool_result","turn_system","steer"]})).await;
    // The live shim stages watch offers even while the host is idle. Exercise
    // that event before the owner input, not only after the send returns.
    let idle = f.runner.open(&key()).await.unwrap();
    let staged = ["pending_landings", "pending_steers"]
        .into_iter()
        .flat_map(|name| idle.fields[name].as_array().into_iter().flatten())
        .map(|offer| offer["id"].as_str().unwrap().to_owned())
        .collect();
    batch(
        &f,
        vec![],
        vec![Step {
            staged,
            ..Default::default()
        }],
    )
    .await;
    let next = call(&f, "session.send", send("next owner input", "next")).await;
    assert_eq!(
        next["state"], "pending",
        "the owner started before the queued steer was staged: {next}"
    );
    assert!(!f.host.session(|session| session.busy));
    let state = f.runner.open(&key()).await.unwrap();
    let offer = &state.fields["pending_steers"][0];
    let id = offer["id"].as_str().unwrap().to_owned();
    let mid = offer["mid"].as_str().unwrap().to_owned();
    batch(
        &f,
        vec![],
        vec![Step {
            staged: vec![id],
            ..Default::default()
        }],
    )
    .await;
    assert!(
        !f.host.session(|session| session.busy),
        "the owner overtook the queued row's asynchronous ingest"
    );
    let queued = f.host.session(|session| {
        session
            .rows
            .iter()
            .map(|raw| serde_json::from_str::<Value>(raw).unwrap())
            .find(|row| row["info"]["id"] == mid)
            .unwrap()
    });
    batch(&f, vec![queued], vec![]).await;
    assert!(f.host.session(|session| session.busy));
    let rows: Vec<Value> = f.host.session(|session| {
        session
            .rows
            .iter()
            .map(|raw| serde_json::from_str(raw).unwrap())
            .collect()
    });
    let queued = rows
        .iter()
        .position(|row| row["info"]["id"] == mid)
        .unwrap();
    let owner = rows
        .iter()
        .position(|row| row["parts"][0]["text"] == "next owner input")
        .unwrap();
    assert!(
        queued < owner,
        "the provider could start before the reminder's native row was written: {rows:?}"
    );
}

#[tokio::test]
async fn a_partial_user_point_read_never_freezes_the_input_before_its_parts_arrive() {
    let f = fixture();
    *f.host.half_write_next_user_row.lock().unwrap() = true;
    call(&f, "session.send", send("half written", "partial")).await;
    let session = f.runner.session(&key()).unwrap().unwrap();
    assert!(f.host.point_reads.load(Ordering::SeqCst) >= 1);
    assert_eq!(
        f.runner
            .store
            .snapshot(&key(), |tx| tx.entry_catalog(&session.lineage))
            .unwrap()
            .end,
        1
    );
    f.host.finish_user_rows();
    f.runner.observe(&key()).await;
    let entry = f
        .runner
        .store
        .snapshot(&key(), |tx| tx.entry_at(&session.lineage, 1))
        .unwrap()
        .unwrap_or_else(|| {
            panic!(
                "input was not ingested: sends={} native={:?} points={}",
                serde_json::to_string(
                    &f.runner
                        .store
                        .read(&key(), |tx| tx.sends::<SendRecord>())
                        .unwrap()
                )
                .unwrap(),
                f.host.session(|session| session.rows.clone()),
                f.host.point_reads.load(Ordering::SeqCst)
            )
        });
    let value: Value = serde_json::from_str(&entry.raw).unwrap();
    assert_eq!(value["parts"][0]["text"], "half written");
    assert_eq!(
        f.runner
            .store
            .snapshot(&key(), |tx| tx.entry_catalog(&session.lineage))
            .unwrap()
            .end,
        2
    );
}

#[tokio::test]
async fn a_large_output_cap_is_safe_on_the_javascript_wire_without_changing_the_frozen_limit() {
    let f = fixture();
    let mut params = send("hello", "large cap");
    params["generation"] = json!({"max_output_tokens":u64::MAX});
    call(&f, "session.send", params).await;
    let opened = f.runner.open(&key()).await.unwrap();
    assert_eq!(
        opened.fields["limits"]["max_output_tokens"],
        9_007_199_254_740_991_u64
    );
    let session = f.runner.session(&key()).unwrap().unwrap();
    assert_eq!(session.frozen["generation"]["max_output_tokens"], u64::MAX);
}

#[tokio::test]
async fn a_chunkable_two_mib_live_call_is_private_and_replaced_by_its_finished_message() {
    let f = fixture();
    let (started, parent) = active(&f).await;
    let (bridge, launch) = super::step_cost_wiring::runner_bridge(&f, &key()).await;
    let live_count = || {
        f.store
            .with_conn(|conn| {
                conn.query_row(
                    "SELECT count(*) FROM harness_runner_live_call WHERE session_ref=?1",
                    [key()],
                    |row| row.get::<_, u64>(0),
                )
            })
            .unwrap()
    };
    let mut live = tool_message(&parent, false);
    let mut args = json!({"large":"x".repeat(2 * 1024 * 1024), "revision":1});
    live["parts"][0]["state"]["input"] = args.clone();
    f.host.history_reads.store(0, Ordering::SeqCst);
    f.host.point_reads.store(0, Ordering::SeqCst);
    let ack = chunked_message(&f, &bridge, &launch, live.clone(), true).await;
    let page = call(&f, "session.read", json!({"max_bytes":4_000_000})).await;
    assert_eq!(
        page["messages"].as_array().unwrap().len(),
        1,
        "a live payload escaped as a finished entry"
    );
    assert_eq!(ack["assigned"], json!([]));
    assert_eq!(
        call(&f, "run.status", json!({"run_id":started["run_id"]})).await["state"],
        "active"
    );
    let held = call(&f, "run.tool_calls", json!({"run_id":started["run_id"]})).await;
    assert_eq!(held["calls"].as_array().unwrap().len(), 1);
    assert_eq!(held["calls"][0]["args"], args);
    assert_eq!(held["calls"][0]["outcome"], "indeterminate");
    assert!(held["calls"][0].get("result_ordinal").is_none());
    assert_eq!(live_count(), 1);
    assert_eq!(f.host.history_reads.load(Ordering::SeqCst), 0);
    assert!(f.host.point_reads.load(Ordering::SeqCst) <= 1);
    args["revision"] = json!(2);
    live["parts"][0]["state"]["input"] = args.clone();
    chunked_message(&f, &bridge, &launch, live.clone(), true).await;
    assert_eq!(
        live_count(),
        1,
        "live updates accumulated instead of replacing the call"
    );
    let stored: String = f
        .store
        .with_conn(|conn| {
            conn.query_row(
                "SELECT record FROM harness_runner_live_call WHERE session_ref=?1",
                [key()],
                |row| row.get(0),
            )
        })
        .unwrap();
    let stored: Value = serde_json::from_str(&stored).unwrap();
    assert_eq!(stored["args"]["revision"], 2);
    assert_eq!(stored["args"], args);
    assert_eq!(
        call(&f, "run.tool_calls", json!({"run_id":started["run_id"]})).await["calls"][0]["args"],
        args
    );
    let mut finished = live.clone();
    finished["info"]["time"]["completed"] = json!(6);
    finished["info"]["finish"] = json!("tool-calls");
    finished["parts"][0]["state"]["status"] = json!("completed");
    finished["parts"][0]["state"]["output"] = json!("finished result");
    chunked_message(&f, &bridge, &launch, finished, false).await;
    assert_eq!(live_count(), 0, "finished ingest left the live copy behind");
    let complete = call(&f, "run.tool_calls", json!({"run_id":started["run_id"]})).await;
    assert_eq!(complete["calls"][0]["args"], args);
    assert_eq!(complete["calls"][0]["outcome"], "succeeded");
    assert_eq!(complete["calls"][0]["result_ordinal"], 2);
    live["info"]["id"] = json!("next-live");
    chunked_message(&f, &bridge, &launch, live, true).await;
    assert_eq!(live_count(), 1);
    // Deletion uses the same journaled lifetime cleanup as expiry, not a role op.
    let mut deleted = f.runner.session(&key()).unwrap().unwrap();
    deleted.ended_reason = Some("deleted".into());
    f.runner.expire(&key(), deleted).await.unwrap();
    assert_eq!(
        live_count(),
        0,
        "session deletion did not erase live arguments"
    );
}

#[tokio::test]
async fn an_oversized_live_payload_refuses_by_name_and_ends_its_run() {
    let f = fixture();
    let (started, _) = active(&f).await;
    let (bridge, launch) = super::step_cost_wiring::runner_bridge(&f, &key()).await;
    let session = f.runner.session(&key()).unwrap().unwrap();
    let mut request = super::step_cost_wiring::envelope(4);
    request["lineage"] = json!(session.lineage);
    request["messages"] =
        json!([{"mid":"oversized-live","live":true,"message_bytes":256_u64 * 1024 * 1024 + 1}]);
    request["steps"] = json!([]);
    let (_, reply) = super::step_cost_wiring::post(
        &bridge.url,
        &launch.token,
        crate::bridge::shim_v4::BATCH,
        &request.to_string(),
    )
    .await;
    assert_eq!(reply["reason"], "message_too_large", "{reply}");
    let status = call(&f, "run.status", json!({"run_id":started["run_id"]})).await;
    assert_eq!(status["state"], "interrupted", "{status}");
    assert_eq!(status["reason"], "message_too_large", "{status}");
    assert_eq!(
        f.runner.open(&key()).await.unwrap().fields["refusal"]["reason"],
        "message_too_large"
    );
}

#[tokio::test]
async fn an_oversized_message_refusal_survives_removing_other_messages_until_its_mid_is_removed() {
    for native_cut in [false, true] {
        let f = fixture();
        active(&f).await;
        let (bridge, launch) = super::step_cost_wiring::runner_bridge(&f, &key()).await;
        let oversized = json!({"info":{"id":"oversized-live","role":"assistant","finish":"stop","time":{"completed":2}},"parts":[{"type":"text","text":"oversized witness"}]});
        let unrelated = json!({"info":{"id":"unrelated-tail","role":"user","time":{"created":3}},"parts":[{"type":"text","text":"remove this instead"}]});
        f.host.push_raw(&oversized.to_string());
        f.host.push_raw(&unrelated.to_string());
        batch(&f, vec![oversized, unrelated], vec![]).await;
        let mut retained: Vec<Value> = f.host.session(|s| {
            s.rows
                .iter()
                .map(|raw| serde_json::from_str(raw).unwrap())
                .collect()
        });
        let mut request = super::step_cost_wiring::envelope(4);
        request["lineage"] = json!(f.runner.session(&key()).unwrap().unwrap().lineage);
        // Declared size reaches the real refusal path without allocating a huge body.
        request["messages"] =
            json!([{"mid":"oversized-live","live":true,"message_bytes":256_u64 * 1024 * 1024 + 1}]);
        request["steps"] = json!([]);
        let (_, reply) = super::step_cost_wiring::post(
            &bridge.url,
            &launch.token,
            crate::bridge::shim_v4::BATCH,
            &request.to_string(),
        )
        .await;
        assert_eq!(reply["reason"], "message_too_large", "{reply}");
        let refusal = json!({"mid":"oversized-live","reason":"message_too_large"});
        assert_eq!(
            f.runner.open(&key()).await.unwrap().fields["refusal"],
            refusal
        );
        f.runner.batch(&key(), empty_batch(&f)).await.unwrap();
        assert_eq!(
            f.runner.open(&key()).await.unwrap().fields["refusal"],
            refusal
        );

        for (removed, still_refused) in [
            (
                if native_cut {
                    "not-a-row"
                } else {
                    "unrelated-tail"
                },
                true,
            ),
            ("oversized-live", false),
        ] {
            retained.retain(|row| row["info"]["id"] != removed);
            let messages = if native_cut {
                let tail = if still_refused {
                    "oversized-live"
                } else {
                    "unrelated-tail"
                };
                let marker = format!("cut-{tail}");
                let summary = format!("summary-{tail}");
                let pair = [
                    json!({"info":{"id":marker,"role":"user","time":{"created":11}},"parts":[{"type":"compaction","tail_start_id":tail}]}),
                    json!({"info":{"id":summary,"role":"assistant","summary":true,"finish":"stop","parentID":marker,"time":{"created":11,"completed":11}},"parts":[{"type":"text","text":"cut"}]}),
                ];
                pair.into_iter()
                    .chain(
                        retained
                            .iter()
                            .filter(|row| {
                                row["info"]["id"] == "oversized-live"
                                    || row["info"]["id"] == "unrelated-tail"
                            })
                            .cloned(),
                    )
                    .collect::<Vec<_>>()
            } else {
                retained.clone()
            };
            let session = f.runner.session(&key()).unwrap().unwrap();
            f.host
                .sessions
                .lock()
                .unwrap()
                .get_mut(&session.host.as_ref().unwrap().id.0)
                .unwrap()
                .rows = messages.iter().map(Value::to_string).collect();
            let mut report = empty_batch(&f);
            report.resync = Some(json!({"reason":"removed","messages":messages}));
            f.runner.batch(&key(), report).await.unwrap();
            let current = f.runner.session(&key()).unwrap().unwrap();
            let present = f
                .runner
                .store
                .snapshot(&key(), |tx| {
                    Ok(tx
                        .entry_ordinal(&current.lineage, "oversized-live")?
                        .is_some())
                })
                .unwrap();
            assert_eq!(present, still_refused);
            let opened = f.runner.open(&key()).await.unwrap();
            assert_ne!(opened.fields["lineage"], json!(session.lineage));
            if still_refused {
                assert_eq!(
                    opened.fields.get("refusal"),
                    Some(&refusal),
                    "removing another MID must not clear the oversized message's refusal"
                );
            } else {
                assert!(
                    opened.fields.get("refusal").is_none_or(Value::is_null),
                    "{opened:?}"
                );
                f.runner.batch(&key(), empty_batch(&f)).await.unwrap();
            }
        }
    }
}

/// The plugin reports a batch its transport refused as over the request limit in
/// a batch that carries only that refusal; the waiting run ends by that name.
#[tokio::test]
async fn a_body_limit_refusal_batch_ends_the_waiting_run_by_name() {
    let f = fixture();
    let (started, _) = active(&f).await;
    let (bridge, launch) = super::step_cost_wiring::runner_bridge(&f, &key()).await;
    let session = f.runner.session(&key()).unwrap().unwrap();
    let mut request = super::step_cost_wiring::envelope(4);
    request["lineage"] = json!(session.lineage);
    request["messages"] = json!([]);
    request["steps"] = json!([]);
    request["refusal"] =
        json!({"reason":"body_limit","detail":"a window batch exceeded the shim request limit"});
    let (_, reply) = super::step_cost_wiring::post(
        &bridge.url,
        &launch.token,
        crate::bridge::shim_v4::BATCH,
        &request.to_string(),
    )
    .await;
    assert_eq!(reply["accepted"], true, "{reply}");
    let status = call(&f, "run.status", json!({"run_id":started["run_id"]})).await;
    assert_eq!(status["state"], "interrupted", "{status}");
    assert_eq!(status["reason"], "body_limit", "{status}");
    assert_eq!(
        f.runner.open(&key()).await.unwrap().fields["refusal"]["reason"],
        "body_limit"
    );
}

/// An empty batch on the session's current lineage, as the shim sends one.
fn empty_batch(f: &Fixture) -> Batch {
    Batch {
        lineage: f.runner.session(&key()).unwrap().unwrap().lineage,
        base: None,
        messages: vec![],
        steps: vec![],
        refusal: None,
        resync: None,
    }
}

#[tokio::test(start_paused = true)]
async fn open_and_batch_refuse_session_busy_when_the_lock_stays_held() {
    use crate::bridge::shim_v4::{SESSION_BUSY, SESSION_LOCK_WAIT};
    let f = fixture();
    active(&f).await;
    let rows = f.host.session(|s| s.rows.len());
    let held = f.runner.lock(&key()).await;
    let started = tokio::time::Instant::now();
    // A request without a deadline would wait for the held lock forever; this bound
    // turns that into a failure instead of a hung test.
    assert_eq!(
        tokio::time::timeout(SESSION_LOCK_WAIT * 3, f.runner.open(&key()))
            .await
            .expect("OPEN waited past its deadline")
            .err(),
        Some(SESSION_BUSY)
    );
    assert_eq!(started.elapsed(), SESSION_LOCK_WAIT);
    let batch = empty_batch(&f);
    assert_eq!(
        tokio::time::timeout(SESSION_LOCK_WAIT * 3, f.runner.batch(&key(), batch))
            .await
            .expect("BATCH waited past its deadline")
            .err(),
        Some(SESSION_BUSY)
    );
    assert_eq!(started.elapsed(), SESSION_LOCK_WAIT * 2);
    drop(held);
    // Once the lock is free both are served again.
    f.runner.open(&key()).await.unwrap();
    f.runner.batch(&key(), empty_batch(&f)).await.unwrap();
    assert_eq!(f.host.session(|s| s.rows.len()), rows);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn open_batch_and_oversize_refusal_answer_store_busy_when_the_writer_stays_held() {
    use crate::bridge::shim_v4::{with_store_wait_for_test, STORE_BUSY};
    let f = fixture();
    active(&f).await;
    let pending_batch = empty_batch(&f);
    // Another writer holds the store's single connection past the bridge's wait.
    let (holding, held) = std::sync::mpsc::channel();
    let (release, released) = std::sync::mpsc::channel::<()>();
    let store = f.store.clone();
    let holder = std::thread::spawn(move || {
        store
            .with_conn(|_| {
                holding.send(()).unwrap();
                released.recv().unwrap();
                Ok(())
            })
            .unwrap();
    });
    held.recv().unwrap();
    let session = key();
    let wait = std::time::Duration::from_millis(25);
    let started = tokio::time::Instant::now();
    let replies = tokio::time::timeout(
        std::time::Duration::from_secs(30),
        with_store_wait_for_test(wait, async {
            tokio::join!(
                f.runner.open(&session),
                f.runner.batch(&session, pending_batch),
                f.runner.refuse_message(&session, "m", "message_too_large"),
            )
        }),
    )
    .await;
    release.send(()).unwrap();
    holder.join().unwrap();
    let ((opened, batched, refused), _) = replies.expect("requests waited behind the held writer");
    assert_eq!(opened.err(), Some(STORE_BUSY));
    assert_eq!(batched.err(), Some(STORE_BUSY));
    assert_eq!(refused.err(), Some(STORE_BUSY));
    assert!(started.elapsed() >= wait);
    // The oversize refusal was never recorded.
    let refusal = f
        .runner
        .store
        .snapshot(&key(), |tx| Ok(tx.transport()?.1["refusal"].clone()))
        .unwrap();
    assert!(refusal.is_null(), "{refusal}");
    f.runner.open(&key()).await.unwrap();
}

#[tokio::test]
async fn a_run_waiting_on_a_held_call_is_the_heads_active_run_while_the_window_is_open() {
    // The opening run finishes, and the shim's window is open: session.head then
    // answers from the stored records without observing the host.
    let f = fixture();
    let opening = call(&f, "session.send", send("opening", "opening")).await;
    f.host.answer(&f.host.only(), "opening answer", None);
    f.observe(&key()).await;
    let head = call(&f, "session.head", json!({})).await;
    assert_eq!(
        head["last_run_state"]["run_id"], opening["run_id"],
        "{head}"
    );
    assert_eq!(head["last_run_state"]["state"], "completed", "{head}");
    f.runner.open(&key()).await.unwrap();
    // The owner's next turn reaches the host, whose model step asks for a tool call the
    // host holds. The landing has not been confirmed yet, as while OpenCode's prompt
    // POST is still being checked against its history.
    *f.host.hold_next_handoff.lock().unwrap() = true;
    let held_turn = call(&f, "session.send", send("held turn", "held-turn")).await;
    assert_eq!(held_turn["state"], "active", "{held_turn}");
    *f.host.held.lock().unwrap() = vec![cortexkit_role_llm_runner::run::HeldCall::new(
        "held-call",
        "read",
        "aft",
        "consent",
        123,
    )];
    let status = call(&f, "run.status", json!({"run_id": held_turn["run_id"]})).await;
    assert_eq!(status["state"], "active", "{status}");
    // The session's most recent run is the held one, and it is not finished.
    let head = call(&f, "session.head", json!({})).await;
    assert_eq!(
        head["last_run_state"]["run_id"], held_turn["run_id"],
        "session.head names an earlier run while the held turn runs: {head}"
    );
    assert_eq!(head["last_run_state"]["state"], "active", "{head}");
}

/// The plugin reports what the model saw of each message with each batch, and the
/// runner keeps those digests, but an open never hands them back: no host reads them,
/// and for a head with tens of thousands of messages the list made the open reply
/// larger than the Pi extension accepts, so every reattach was refused.
#[tokio::test]
async fn an_open_carries_no_model_digests() {
    let f = fixture();
    let (_, parent) = active(&f).await;
    let reply = tool_message(&parent, true);
    f.host.push_raw(&reply.to_string());
    let message = |model_digest: &str| Message {
        live: false,
        point_read: false,
        mid: "tool-step".into(),
        digest: store::transcript::digest(&reply),
        model_digest: Some(model_digest.into()),
        edit: None,
        message: reply.clone(),
        tags: vec![],
        tag_rendered: Some(false),
    };
    let (first, second) = ("a".repeat(64), "b".repeat(64));
    let lineage = f.runner.session(&key()).unwrap().unwrap().lineage;
    f.runner
        .batch(
            &key(),
            Batch {
                lineage: lineage.clone(),
                base: None,
                messages: vec![message(&first)],
                steps: vec![],
                refusal: None,
                resync: None,
            },
        )
        .await
        .unwrap();
    let open = f.runner.open(&key()).await.unwrap();
    assert!(
        open.fields.get("frozen_digests").is_none(),
        "{:?}",
        open.fields
    );
    // A message the runner already holds keeps the digest it was stored with.
    f.runner
        .batch(
            &key(),
            Batch {
                lineage: lineage.clone(),
                base: None,
                messages: vec![message(&second)],
                steps: vec![],
                refusal: None,
                resync: None,
            },
        )
        .await
        .unwrap();
    let open = f.runner.open(&key()).await.unwrap();
    assert!(
        open.fields.get("frozen_digests").is_none(),
        "{:?}",
        open.fields
    );
    // The tool result was edited while the host was stopped: the resync replaces the
    // window and its digests.
    let mut window: Vec<Value> = f.host.session(|s| {
        s.rows
            .iter()
            .map(|row| serde_json::from_str(row).unwrap())
            .collect()
    });
    for row in &mut window {
        if row["info"]["id"] == "tool-step" {
            row["parts"][0]["state"]["output"] = json!("edited while stopped");
        }
    }
    let reported: Vec<Message> = window
        .iter()
        .map(|value| Message {
            live: false,
            point_read: false,
            mid: value["info"]["id"].as_str().unwrap().into(),
            digest: store::transcript::digest(value),
            model_digest: Some(second.clone()),
            edit: None,
            message: value.clone(),
            tags: vec![],
            tag_rendered: Some(false),
        })
        .collect();
    f.runner
        .batch(
            &key(),
            Batch {
                lineage: lineage.clone(),
                base: None,
                messages: reported,
                steps: vec![],
                refusal: None,
                resync: Some(json!({"id": uuid::Uuid::new_v4().to_string(), "offset": 0,
                    "final": true, "reason": "frozen_changed"})),
            },
        )
        .await
        .unwrap();
    let after = f.runner.session(&key()).unwrap().unwrap().lineage;
    assert_ne!(after, lineage, "a resync starts a new lineage");
    let open = f.runner.open(&key()).await.unwrap();
    assert!(
        open.fields.get("frozen_digests").is_none(),
        "{:?}",
        open.fields
    );
}

/// An answer that finishes after the last model step has no later message-list update
/// to bring its parts, so the plugin sends its id with no parts and the runner reads
/// the completed answer from the host (a point read). A model digest sent with that
/// partless message describes it, not the answer the runner stores, so the runner
/// keeps none, and the next host start never compares the host's copy against it.
#[tokio::test]
async fn a_point_read_message_keeps_no_model_digest_from_its_placeholder() {
    let f = fixture();
    let (_, parent) = active(&f).await;
    let reply = tool_message(&parent, true);
    f.host.push_raw(&reply.to_string());
    let placeholder = json!({"info": reply["info"], "parts": []});
    let lineage = f.runner.session(&key()).unwrap().unwrap().lineage;
    f.runner
        .batch(
            &key(),
            Batch {
                lineage,
                base: None,
                messages: vec![Message {
                    live: false,
                    point_read: true,
                    mid: "tool-step".into(),
                    digest: store::transcript::digest(&placeholder),
                    model_digest: Some("c".repeat(64)),
                    edit: None,
                    message: placeholder,
                    tags: vec![],
                    tag_rendered: Some(false),
                }],
                steps: vec![],
                refusal: None,
                resync: None,
            },
        )
        .await
        .unwrap();
    let open = f.runner.open(&key()).await.unwrap();
    assert!(
        open.fields
            .get("frozen_digests")
            .is_none_or(|digests| digests.get("tool-step").is_none()),
        "a point-read message kept its placeholder's digest: {:?}",
        open.fields.get("frozen_digests")
    );
}
