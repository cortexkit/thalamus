use super::*;
use crate::bridge::shim_v4::{Batch, Message, WindowIngest};

fn key() -> String {
    owner().session_ref().unwrap()
}

fn advance(f: &Fixture, ms: u64) {
    f.clock.fetch_add(ms, Ordering::SeqCst);
}

async fn finished() -> compaction_tests::Hosted {
    let h = compaction_tests::hosted();
    let mut opening = send("idle-opening", "opening");
    opening["plan"] = compaction_tests::rendering_plan();
    h.f.call(&owner(), "session.send", opening).await.unwrap();
    h.f.host.answer(&h.f.host.only(), "answer", None);
    h.f.observe(&key()).await;
    h
}

#[tokio::test]
async fn parked_send_continues_the_same_history_and_tags() {
    let mut h = finished().await;
    let before = h.read().await;
    let session = h.f.runner.session(&key()).unwrap().unwrap();
    let original_host = session.host.clone().unwrap();
    let status =
        h.f.call(&owner(), "send.status", json!({"send_id":"opening"}))
            .await
            .unwrap();
    advance(&h.f, 60_001);
    h.f.runner.sweep().await;
    let parked = h.f.runner.session(&key()).unwrap().unwrap();
    assert!(parked.parked, "idle private server was not parked");
    assert_eq!(parked.ended_reason, None);
    assert!(h.f.host.sessions.lock().unwrap()[&original_host.id.0].ended);
    assert!(!h.f.host.sessions.lock().unwrap()[&original_host.id.0].deleted);
    assert_eq!(
        h.read().await,
        before,
        "cached read must preserve tags and envelopes"
    );
    assert_eq!(
        h.f.call(&owner(), "send.status", json!({"send_id":"opening"}))
            .await
            .unwrap(),
        status
    );
    assert_eq!(
        h.f.host.launches.lock().unwrap().len(),
        1,
        "cached reads woke the host"
    );
    h.restart();
    h.f.runner.recover().await.unwrap();
    assert_eq!(
        h.f.host.launches.lock().unwrap().len(),
        1,
        "module restart woke a parked host"
    );
    h.f.call(&owner(), "session.send", send("idle-next", "next"))
        .await
        .unwrap();
    let resumed = h.f.runner.session(&key()).unwrap().unwrap();
    assert!(!resumed.parked);
    assert_eq!(resumed.lineage, session.lineage);
    assert_eq!(resumed.host.unwrap().native_id, original_host.native_id);
    assert_eq!(h.f.host.launches.lock().unwrap().len(), 2);
    h.f.host.answer(&h.f.host.only(), "second answer", None);
    h.f.observe(&key()).await;
    let after = h.read().await;
    let old = before["messages"].as_array().unwrap();
    assert_eq!(&after["messages"].as_array().unwrap()[..old.len()], old);
    assert_eq!(after["messages"].as_array().unwrap().len(), old.len() + 2);
    assert_eq!(h.f.host.history_reads.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn parked_batch_is_unacknowledged_until_relaunch_and_replayed_once() {
    let h = finished().await;
    let reference = key();
    let parent = h.f.host.session(|host| {
        serde_json::from_str::<Value>(&host.rows[0]).unwrap()["info"]["id"].clone()
    });
    let message = json!({"info":{"id":"delayed-finish","role":"assistant","parentID":parent,
        "finish":"stop","time":{"created":7,"completed":8}},
        "parts":[{"id":"delayed-text","type":"text","text":"already in native history"}]});
    h.f.host.push_raw(&message.to_string());
    let lineage = h.f.runner.session(&reference).unwrap().unwrap().lineage;
    let retry = || Batch {
        lineage: lineage.clone(),
        base: None,
        messages: vec![Message {
            mid: "delayed-finish".into(),
            live: false,
            point_read: false,
            digest: store::transcript::digest(&message),
            tags: vec![],
            tag_rendered: Some(false),
            message: message.clone(),
        }],
        steps: vec![],
        refusal: None,
        resync: None,
    };
    advance(&h.f, 60_001);
    h.f.runner.sweep().await;
    assert!(h.f.runner.session(&reference).unwrap().unwrap().parked);
    assert_eq!(
        h.f.runner.batch(&reference, retry()).await.unwrap_err(),
        "host_parked"
    );
    assert!(h
        .f
        .runner
        .store
        .snapshot(&reference, |tx| tx.message_assignment("delayed-finish"))
        .unwrap()
        .is_none());
    {
        let _guard = h.f.runner.lock(&reference).await;
        h.f.runner.awaken(&reference).await.unwrap();
    }
    h.f.runner.open(&reference).await.unwrap();
    let first = h.f.runner.batch(&reference, retry()).await.unwrap();
    let count =
        h.f.runner
            .store
            .snapshot(&reference, |tx| tx.entry_catalog(&lineage))
            .unwrap()
            .entry_count;
    let again = h.f.runner.batch(&reference, retry()).await.unwrap();
    assert_eq!(
        serde_json::to_value(first.assigned).unwrap(),
        serde_json::to_value(again.assigned).unwrap()
    );
    assert_eq!(
        h.f.runner
            .store
            .snapshot(&reference, |tx| tx.entry_catalog(&lineage))
            .unwrap()
            .entry_count,
        count
    );
    let page = h.read().await;
    assert_eq!(
        page["messages"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|row| row["mid"] == "delayed-finish")
            .count(),
        1
    );
}

#[tokio::test]
async fn an_active_run_and_its_held_call_are_never_parked() {
    let f = fixture();
    let reply = f
        .call(&owner(), "session.send", send("idle-held", "held"))
        .await
        .unwrap();
    *f.host.held.lock().unwrap() = vec![cortexkit_role_llm_runner::run::HeldCall::new(
        "held-call",
        "read",
        "aft",
        "consent",
        123,
    )];
    let host = f.host.only();
    f.host.sessions.lock().unwrap().get_mut(&host).unwrap().busy = false;
    f.observe(&key()).await;
    let before = f
        .call(&owner(), "run.status", json!({"run_id":reply["run_id"]}))
        .await
        .unwrap();
    advance(&f, 1_000_000);
    f.runner.sweep().await;
    assert!(!f.runner.session(&key()).unwrap().unwrap().parked);
    assert_eq!(
        f.call(&owner(), "run.status", json!({"run_id":reply["run_id"]}))
            .await
            .unwrap(),
        before
    );
    assert!(before["held_calls"].as_array().unwrap().len() == 1);
    assert!(!f.host.session(|session| session.ended));
}

#[tokio::test]
async fn held_tool_records_survive_parking_and_relaunch() {
    let h = compaction_tests::hosted();
    let mut opening = send("held work", "first");
    opening["plan"] = compaction_tests::plan();
    let reply = h.f.call(&owner(), "session.send", opening).await.unwrap();
    *h.f.host.held.lock().unwrap() = vec![cortexkit_role_llm_runner::run::HeldCall::new(
        "read", "read", "aft", "consent", 123,
    )];
    h.f.observe(&key()).await;
    let held =
        h.f.call(&owner(), "run.status", json!({"run_id":reply["run_id"]}))
            .await
            .unwrap();
    assert_eq!(held["held_calls"][0]["call_key"], "read");
    h.f.host.answer(&h.f.host.only(), "tool", Some("read"));
    h.f.host.held.lock().unwrap().clear();
    h.f.observe(&key()).await;
    // A completed run may retain tool-call records for later explicit readers.
    // A still-running held call is covered by the active-run exclusion test.
    let runs: Vec<RunRecord> = h.f.runner.store.snapshot(&key(), |tx| tx.runs()).unwrap();
    let run_id = &runs[0].run_id;
    let calls =
        h.f.call(&owner(), "run.tool_calls", json!({"run_id":run_id}))
            .await
            .unwrap();
    let page = h.read().await;
    let call_bytes = calls.to_string();
    assert!(!calls["calls"].as_array().unwrap().is_empty());
    advance(&h.f, 60_001);
    h.f.runner.sweep().await;
    assert!(h.f.runner.session(&key()).unwrap().unwrap().parked);
    assert_eq!(h.read().await.to_string(), page.to_string());
    assert_eq!(
        h.f.call(&owner(), "run.tool_calls", json!({"run_id":run_id}))
            .await
            .unwrap(),
        calls
    );
    h.f.call(&owner(), "session.send", send("after-held", "next"))
        .await
        .unwrap();
    let after = h.read().await;
    let old = page["messages"].as_array().unwrap();
    assert_eq!(&after["messages"].as_array().unwrap()[..old.len()], old);
    let after_calls =
        h.f.call(&owner(), "run.tool_calls", json!({"run_id":run_id}))
            .await
            .unwrap();
    assert_eq!(after_calls.to_string(), call_bytes);
}

#[tokio::test]
async fn idle_backstop_ends_an_abandoned_run_and_lands_nothing_afterwards() {
    let f = fixture();
    let reply = f
        .call(&owner(), "session.send", send("idle-stuck", "stuck"))
        .await
        .unwrap();
    let host = f.host.only();
    f.host.sessions.lock().unwrap().get_mut(&host).unwrap().busy = false;
    f.runner.sweep().await;
    advance(&f, 299_999);
    f.runner.sweep().await;
    let status = f
        .call(&owner(), "run.status", json!({"run_id":reply["run_id"]}))
        .await
        .unwrap();
    assert_eq!(status["state"], "active");
    advance(&f, 2);
    f.runner.sweep().await;
    let result = f
        .call(&owner(), "run.result", json!({"run_id":reply["run_id"]}))
        .await
        .unwrap();
    assert_eq!(result["state"], "interrupted");
    assert_eq!(result["reason"], "host_exited");
    let ended: RunRecord = f
        .runner
        .store
        .snapshot(&key(), |tx| tx.run_state(reply["run_id"].as_str().unwrap()))
        .unwrap()
        .unwrap();
    assert_eq!(
        ended.end_detail,
        Some(json!({"cause":"idle_backstop","stall_ms":300_001}))
    );
    assert!(result.get("detail").is_none());
    assert!(f.runner.session(&key()).unwrap().unwrap().parked);
    let rows = f.host.sessions.lock().unwrap()[&host].rows.clone();
    let requests = f.host.sessions.lock().unwrap()[&host].model_requests;
    advance(&f, 1_000_000);
    f.runner.sweep().await;
    assert_eq!(f.host.sessions.lock().unwrap()[&host].rows, rows);
    assert_eq!(
        f.host.sessions.lock().unwrap()[&host].model_requests,
        requests
    );
    assert_eq!(f.host.launches.lock().unwrap().len(), 1);
    assert_eq!(
        f.call(&owner(), "run.result", json!({"run_id":reply["run_id"]}))
            .await
            .unwrap(),
        result
    );
}

async fn executing_tool_stays_active(tool: &str) {
    let f = fixture();
    let reply = f
        .call(&owner(), "session.send", send("waiting", "waiting"))
        .await
        .unwrap();
    let parent = f
        .host
        .session(|s| serde_json::from_str::<Value>(&s.rows[0]).unwrap()["info"]["id"].clone());
    f.host.push_raw(&json!({"info":{"id":"waiting-assistant","role":"assistant","parentID":parent,"time":{"created":5}},
        "parts":[{"id":"waiting-tool","type":"tool","tool":tool,"callID":"waiting-call","state":{"status":"running","input":{}}}]}).to_string());
    f.observe(&key()).await;
    let host = f.host.only();
    f.host.sessions.lock().unwrap().get_mut(&host).unwrap().busy = false;
    f.runner.sweep().await;
    advance(&f, 1_000_000);
    f.runner.sweep().await;
    assert_eq!(
        f.call(&owner(), "run.status", json!({"run_id":reply["run_id"]}))
            .await
            .unwrap()["state"],
        "active"
    );
    assert!(!f.runner.session(&key()).unwrap().unwrap().parked);
    assert!(!f.host.sessions.lock().unwrap()[&host].ended);
}

#[tokio::test]
async fn an_executing_tool_is_not_an_idle_stall() {
    executing_tool_stays_active("read").await;
}

#[tokio::test]
async fn a_permission_prompt_inside_a_tool_is_not_an_idle_stall() {
    // OpenCode awaits permission inside the running tool and normally stays Busy.
    // A recorded running call also protects it if the host briefly reports Idle.
    executing_tool_stays_active("bash").await;
}

#[tokio::test]
async fn a_question_waiting_on_a_person_is_not_an_idle_stall() {
    executing_tool_stays_active("question").await;
}

#[tokio::test]
async fn new_events_reset_the_idle_backstop_and_busy_hosts_have_no_deadline() {
    let f = fixture();
    let reply = f
        .call(&owner(), "session.send", send("idle-events", "stuck"))
        .await
        .unwrap();
    advance(&f, 1_000_000);
    f.runner.sweep().await;
    assert_eq!(
        f.call(&owner(), "run.status", json!({"run_id":reply["run_id"]}))
            .await
            .unwrap()["state"],
        "active"
    );
    let host = f.host.only();
    f.host.sessions.lock().unwrap().get_mut(&host).unwrap().busy = false;
    f.runner.sweep().await;
    advance(&f, 299_999);
    f.runner.ingest_events(&key(), crate::bridge::shim_v4::EventBatch {
        batch: vec![json!({"type":"message.part.delta","properties":{"messageID":"live","partID":"text","field":"text","delta":"progress"}})],
        gap: false,
    }).await.unwrap();
    f.runner.sweep().await;
    advance(&f, 299_999);
    f.runner.sweep().await;
    assert_eq!(
        f.call(&owner(), "run.status", json!({"run_id":reply["run_id"]}))
            .await
            .unwrap()["state"],
        "active"
    );
    advance(&f, 2);
    f.runner.sweep().await;
    assert_eq!(
        f.call(&owner(), "run.status", json!({"run_id":reply["run_id"]}))
            .await
            .unwrap()["state"],
        "interrupted"
    );
}

#[tokio::test]
async fn a_new_finished_batch_resets_the_backstop_without_display_events() {
    let f = fixture();
    let reply = f
        .call(&owner(), "session.send", send("stuck", "batch-progress"))
        .await
        .unwrap();
    let host = f.host.only();
    f.host.sessions.lock().unwrap().get_mut(&host).unwrap().busy = false;
    f.runner.sweep().await;
    advance(&f, 299_999);
    let parent = f
        .host
        .session(|s| serde_json::from_str::<Value>(&s.rows[0]).unwrap()["info"]["id"].clone());
    let message = json!({"info":{"id":"fresh-progress","role":"assistant","parentID":parent,
        "finish":"unknown","time":{"created":5,"completed":6}},
        "parts":[{"id":"fresh-text","type":"text","text":"new committed progress"}]});
    f.host.push_raw(&message.to_string());
    let lineage = f.runner.session(&key()).unwrap().unwrap().lineage;
    f.runner
        .batch(
            &key(),
            Batch {
                lineage,
                base: None,
                messages: vec![Message {
                    mid: "fresh-progress".into(),
                    live: false,
                    point_read: false,
                    digest: store::transcript::digest(&message),
                    tags: vec![],
                    tag_rendered: Some(false),
                    message,
                }],
                steps: vec![],
                refusal: None,
                resync: None,
            },
        )
        .await
        .unwrap();
    advance(&f, 2);
    f.runner.sweep().await;
    let run: RunRecord = f
        .runner
        .store
        .snapshot(&key(), |tx| tx.run_state(reply["run_id"].as_str().unwrap()))
        .unwrap()
        .unwrap();
    assert_eq!(
        run.state, "active",
        "a new batch did not reset the idle deadline"
    );
    advance(&f, 299_999);
    f.runner.sweep().await;
    let run: RunRecord = f
        .runner
        .store
        .snapshot(&key(), |tx| tx.run_state(reply["run_id"].as_str().unwrap()))
        .unwrap()
        .unwrap();
    assert_eq!(run.state, "interrupted");
}
