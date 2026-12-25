//! What a steer sent while a run is active decodes: the runs in progress and the sends
//! still waiting, never the session's earlier runs and sends.
use super::*;

fn key() -> String {
    owner().session_ref().unwrap()
}

/// A user prompt as the OpenCode 2 stand-in stores it.
fn prompt(id: &str) -> Value {
    json!({"id": id, "type": "user", "time": {"created": 1}, "text": "hello"})
}

/// A finished OpenCode 2 reply whose step ran tool call `call`.
fn answer(mid: &str, call: &str, terminal: bool) -> Value {
    json!({"id": mid, "type": "assistant", "time": {"created": 10, "completed": 11},
        "finish": if terminal { "stop" } else { "tool-calls" },
        "content": [{"type": "tool", "id": call, "name": "read", "state": {
            "status": "completed", "input": {}, "content": [{"type": "text", "text": "result"}]}}]})
}

/// The records a steer sent to an active run decodes, on a session that already holds
/// `earlier` finished runs, each with its send and a call, and an active run of a few
/// steps. The history is written straight into the store, as its intake would, so only
/// the steer is measured.
async fn steer_cost(earlier: usize) -> store::records::Cost {
    use cortexkit_role_llm_runner::tool_calls::RunToolCall;
    let f = fixture();
    let reply = f
        .call(&owner(), "session.send", send("hello", "first"))
        .await
        .unwrap();
    let active_id = reply["run_id"].as_str().unwrap().to_owned();
    f.handover_finished(&key()).await;
    f.observe(&key()).await;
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
    let first: Value = f.host.session(|host| host.rows[0].clone());
    let mut raw = Vec::new();
    let mut owners = Vec::new();
    fn push(raw: &mut Vec<String>, owners: &mut Vec<String>, message: Value, owner: &str) -> u64 {
        let ordinal = raw.len() as u64;
        raw.push(message.to_string());
        owners.push(owner.into());
        ordinal
    }
    let mut old = Vec::new();
    for index in 0..earlier {
        let id = format!("old-run-{index:05}");
        let user = format!("old-user-{index:05}");
        let mid = format!("old-answer-{index:05}");
        let call = format!("old-call-{index:05}");
        push(&mut raw, &mut owners, prompt(&user), &id);
        let ordinal = push(&mut raw, &mut owners, answer(&mid, &call, true), &id);
        old.push((id, user, call, ordinal));
    }
    let mut parent = first["id"].as_str().unwrap().to_owned();
    push(&mut raw, &mut owners, first.clone(), &active_id);
    // The steer joins the active run and loads it whole, so that run keeps a few steps;
    // only the earlier runs and sends grow.
    let mut ongoing = Vec::new();
    for index in 0..3 {
        parent = format!("active-steer-{index:05}");
        let send = format!("active-send-{index:05}");
        let mid = format!("active-answer-{index:05}");
        let call = format!("active-call-{index:05}");
        push(&mut raw, &mut owners, prompt(&parent), &active_id);
        let ordinal = push(
            &mut raw,
            &mut owners,
            answer(&mid, &call, false),
            &active_id,
        );
        ongoing.push((send, parent.clone(), mid, call, ordinal));
    }
    let ordinal = push(
        &mut raw,
        &mut owners,
        answer("active-last", "active-last-call", false),
        &active_id,
    );
    ongoing.push((
        String::new(),
        parent.clone(),
        "active-last".into(),
        "active-last-call".into(),
        ordinal,
    ));
    f.store.with_conn(|conn| {
        for table in ["harness_runner_entry_media","harness_runner_entry_part","harness_runner_entry","harness_runner_window_tag","harness_runner_message_index","harness_runner_run_summary"] { conn.execute(&format!("DELETE FROM {table} WHERE session_ref=?1"),[key()])?; }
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
            for (id, user, call, ordinal) in &old {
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
            Ok(())
        })
        .unwrap();
    store::records::take_cost();
    let mut request = send("steer the active run", "measured-steer");
    request["delivery"] = json!("steer");
    let reply = f.call(&owner(), "session.send", request).await.unwrap();
    assert!(reply.get("error").is_none(), "{reply}");
    store::records::take_cost()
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
    let small = steer_cost(250).await;
    let large = steer_cost(5_000).await;
    eprintln!("steer with 250 earlier runs: {small:?}; with 5000: {large:?}");
    assert_eq!(
        small.decoded[0], large.decoded[0],
        "a steer decoded earlier sends"
    );
    for (kind, name) in [(1, "runs"), (2, "calls")] {
        assert!(
            large.decoded[kind] <= small.decoded[kind] + 10,
            "a steer decoded earlier {name}: {small:?} against {large:?}"
        );
    }
}
