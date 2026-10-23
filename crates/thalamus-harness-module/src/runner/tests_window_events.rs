//! Lifecycle and receipt evidence through the same batches the live shim sends.
use super::*;
use crate::bridge::shim_v4::{AppliedLanding, Batch, Message, Step, WindowIngest};
use sha2::Digest;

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
    serde_json::from_str(&f.runner.dispatch(&owner(), body.as_bytes()).await.unwrap()).unwrap()
}

async fn batch(f: &Fixture, messages: Vec<Value>, steps: Vec<Step>) {
    batch_impl(f, messages, steps, false).await;
}

async fn batch_impl(f: &Fixture, messages: Vec<Value>, steps: Vec<Step>, point_read: bool) {
    let session = f.runner.session(&key()).unwrap().unwrap();
    let messages = messages
        .into_iter()
        .map(|message| Message {
            point_read,
            mid: message["info"]["id"].as_str().unwrap().into(),
            digest: store::transcript::digest(&message),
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
        json!({"send_id":"reminder","prompt":"keep §77§ exactly\n\n🦀","delivery":["tool_result"]}),
    )
    .await;
    let submission = pending["submission_id"].as_str().unwrap().to_owned();
    let id = proof_for(&f, &submission);
    let state = f.runner.open(&key()).await.unwrap();
    let landing = &state.fields["pending_landings"][0];
    assert_eq!(landing["id"], id);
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
    assert_eq!(entries.entry_count, 3, "a replay appended another reminder");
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
            .entry_count,
        2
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
    let (rows, _, _) = steady_batch_cost().await;
    assert!(rows <= 6, "a two-message batch read {rows} entry bodies");
}

#[tokio::test]
async fn steady_step_reads_no_host_history() {
    let (_, lists, points) = steady_batch_cost().await;
    assert_eq!(lists, 0);
    assert!(points <= 1, "a steady batch made {points} point reads");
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

/// Seed the complete pre-step history before taking counters. Completed runs,
/// delivered sends, a long active run, and opaque call cursors all grow together.
async fn history_work(size: usize) -> Work {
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
    for index in 0..size / 4 - 1 {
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
    assert_eq!(raw.len(), size);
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
    let entries = store::entries::take_visits();
    Work {
        rows_read: entries.body_rows,
        bytes_read: entries.body_bytes,
        rows_written: entries.written_rows,
        bytes_written: entries.written_bytes,
        records: store::records::take_cost(),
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
