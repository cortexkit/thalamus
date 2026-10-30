use super::*;
use crate::session_events::{Bus, Notice, Publisher};
use cortexkit_role_llm_runner::step_events::{decode_step_finished, StepFinished};

struct CapturedBus {
    runner: Arc<Runner>,
    notices: Mutex<Vec<Notice>>,
}

#[async_trait::async_trait]
impl Bus for CapturedBus {
    async fn publish(&self, notice: &Notice) -> Result<(), &'static str> {
        let hint = decode_step_finished(&notice.subject("acme").unwrap(), notice.body.as_bytes())
            .expect("the exact published body satisfies the closed contract");
        let ordinal = self
            .runner
            .store
            .snapshot(&hint.session_ref, |tx| {
                tx.entry_ordinal(
                    &hint.log_incarnation,
                    hint.harness_step_ref.as_ref().unwrap(),
                )
            })
            .unwrap();
        assert_eq!(
            ordinal,
            Some(hint.seq),
            "publish preceded native durability"
        );
        self.notices.lock().unwrap().push(notice.clone());
        Ok(())
    }
}

fn publisher(f: &Fixture) -> (Arc<Publisher>, CapturedBus) {
    let publisher = Publisher::open(f.store.clone(), &crate::health::Health::default()).unwrap();
    f.runner.set_step_publisher(publisher.clone());
    let bus = CapturedBus {
        runner: f.runner.clone(),
        notices: Mutex::new(Vec::new()),
    };
    (publisher, bus)
}

pub(super) async fn assert_native_hints(
    publisher: &Publisher,
    runner: Arc<Runner>,
    expected: usize,
) {
    assert!(expected > 0);
    assert_eq!(publisher.snapshot()["queued"], expected);
    let bus = CapturedBus {
        runner,
        notices: Mutex::new(Vec::new()),
    };
    for _ in 0..expected {
        publisher.flush_one(&bus).await;
    }
    let notices = bus.notices.lock().unwrap();
    assert_eq!(notices.len(), expected);
    for notice in notices.iter() {
        let hint: StepFinished = serde_json::from_str(&notice.body).unwrap();
        assert!(hint.step_id.starts_with("msg_"), "not a native OpenCode id");
        assert_eq!(
            hint.harness_step_ref.as_deref(),
            Some(hint.step_id.as_str())
        );
    }
}

async fn begin(f: &Fixture) -> (String, Value) {
    let reply = f
        .call(&owner(), "session.send", send("private prompt", "first"))
        .await
        .unwrap();
    let parent = f
        .host
        .session(|s| serde_json::from_str::<Value>(&s.rows[0]).unwrap()["info"]["id"].clone());
    (reply["run_id"].as_str().unwrap().into(), parent)
}

fn step(parent: &Value) -> Value {
    json!({
        "info": {"id":"msg_native_1", "role":"assistant", "parentID":parent,
            "providerID":"anthropic", "modelID":"claude-opus-5", "finish":"stop",
            "time":{"created":1000001,"completed":1000002},
            "tokens":{"input":12,"output":300,"reasoning":20,"cache":{"read":48000,"write":2000}},
            "project_root":"/private/folder", "prompt":"private prompt"},
        "parts":[{"id":"text","type":"text","text":"private answer"},
            {"id":"tool","type":"tool","tool":"secret_tool","callID":"secret_call",
                "state":{"status":"completed","input":{"secret":"private argument"},"output":"private result"}}]
    })
}

fn idle(f: &Fixture) {
    let id = f.host.only();
    f.host.sessions.lock().unwrap().get_mut(&id).unwrap().busy = false;
}

#[tokio::test]
async fn completed_live_step_publishes_one_content_free_hint_after_commit() {
    let f = fixture();
    let (publisher, bus) = publisher(&f);
    let (run, parent) = begin(&f).await;
    assert_eq!(publisher.snapshot()["queued"], 0);
    f.host.push_raw(&step(&parent).to_string());
    idle(&f);
    let key = owner().session_ref().unwrap();
    f.observe(&key).await;
    assert_eq!(
        publisher.snapshot()["queued"],
        1,
        "completed step queued no hint"
    );
    f.observe(&key).await;
    assert_eq!(
        publisher.snapshot()["queued"],
        1,
        "replayed batch duplicated a hint"
    );
    publisher.flush_one(&bus).await;
    publisher.flush_one(&bus).await;
    let notices = bus.notices.lock().unwrap();
    assert_eq!(notices.len(), 1);
    let notice = &notices[0];
    assert_eq!(
        notice.subject("acme").unwrap(),
        "ck.acme.live.thalamus-harness.step.finished.v1"
    );
    let lineage = f.runner.session(&key).unwrap().unwrap().lineage;
    let body: Value = serde_json::from_str(&notice.body).unwrap();
    assert_eq!(
        body,
        json!({
            "runner":"thalamus-harness", "session_ref":key, "log_incarnation":lineage, "seq":1,
            "run_id":run, "step_id":"msg_native_1", "attempt":1, "terminal_status":"completed",
            "harness_step_ref":"msg_native_1", "harness":"opencode", "session":owner().identity.session,
            "provider":"anthropic", "model":"claude-opus-5", "input_tokens":12,
            "cached_input_tokens":48000, "cache_write_tokens":2000, "output_tokens":320,
            "reasoning_tokens":20, "reasoning_included_in_output":true, "finish_reason":"stop",
            "started_at_ms":1000001, "finished_at_ms":1000002
        })
    );
    for secret in [
        "private",
        "secret_tool",
        "secret_call",
        "project_root",
        "prompt",
        "parts",
    ] {
        assert!(!notice.body.contains(secret), "hint leaked {secret}");
    }
    println!("STEP_HINT_EXAMPLE_BODY {}", notice.body);
    let retained: (String, Option<u64>) = f
        .store
        .with_conn(|conn| {
            conn.query_row(
                "SELECT body,published_at FROM harness_event_body WHERE event_key=?1",
                [&notice.event_key],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
        })
        .unwrap();
    assert_eq!(retained.0, notice.body);
    assert!(retained.1.is_some());
    assert_eq!(publisher.snapshot()["queued"], 0);
}

#[tokio::test]
async fn refused_plugin_step_publishes_no_hint() {
    let h = compaction_tests::hosted();
    h.admit().await;
    h.read().await;
    let (publisher, bus) = publisher(&h.f);
    let reply =
        h.f.call(&owner(), "session.send", send("second", "second"))
            .await
            .unwrap();
    let key = owner().session_ref().unwrap();
    h.f.runner
        .refuse_compaction_step(&key, "host_compaction_enabled")
        .await
        .unwrap();
    idle(&h.f);
    let status =
        h.f.call(&owner(), "run.status", json!({"run_id":reply["run_id"]}))
            .await
            .unwrap();
    assert_eq!(status["state"], "error");
    assert_eq!(status["error"]["provider_code"], "compaction_unavailable");
    publisher.flush_one(&bus).await;
    assert_eq!(publisher.snapshot()["queued"], 0);
    assert!(bus.notices.lock().unwrap().is_empty());
}

#[tokio::test]
async fn rolled_back_live_entry_publishes_no_hint() {
    use crate::runner::store::{transcript::NewEntry, window::WindowInput};
    let f = fixture();
    let (publisher, bus) = publisher(&f);
    let (run, parent) = begin(&f).await;
    let key = owner().session_ref().unwrap();
    let session = f.runner.session(&key).unwrap().unwrap();
    let raw = step(&parent).to_string();
    let result: Result<(), _> = f.runner.store.write(&key, |tx| {
        let assigned = tx.ingest_window(
            &session,
            &[WindowInput {
                entry: NewEntry {
                    raw: &raw,
                    written_at: 1000002,
                    run_id: Some(&run),
                    delivered_as: None,
                    tag_rendered: false,
                },
                tags: &[],
            }],
            None,
        )?;
        assert_eq!(assigned.len(), 1);
        Err(rusqlite::Error::InvalidQuery)
    });
    assert!(result.is_err());
    assert_eq!(
        f.runner
            .store
            .snapshot(&key, |tx| tx
                .entry_ordinal(&session.lineage, "msg_native_1"))
            .unwrap(),
        None
    );
    publisher.flush_one(&bus).await;
    assert_eq!(publisher.snapshot()["queued"], 0);
    assert!(bus.notices.lock().unwrap().is_empty());
}

#[tokio::test]
async fn resync_reingest_publishes_no_hint() {
    let f = fixture();
    let (publisher, bus) = publisher(&f);
    let (_, parent) = begin(&f).await;
    let key = owner().session_ref().unwrap();
    f.host.push_raw(&step(&parent).to_string());
    idle(&f);
    f.observe(&key).await;
    publisher.flush_one(&bus).await;
    assert_eq!(bus.notices.lock().unwrap().len(), 1);
    let old = f.runner.session(&key).unwrap().unwrap().lineage;
    let user = f
        .host
        .session(|s| serde_json::from_str::<Value>(&s.rows[0]).unwrap());
    super::lineage::resync(&f, vec![user.clone()]).await;
    super::lineage::resync(&f, vec![user, step(&parent)]).await;
    let new = f.runner.session(&key).unwrap().unwrap().lineage;
    assert_ne!(old, new);
    assert!(f
        .runner
        .store
        .snapshot(&key, |tx| tx.entry_ordinal(&new, "msg_native_1"))
        .unwrap()
        .is_some());
    publisher.flush_one(&bus).await;
    assert_eq!(publisher.snapshot()["queued"], 0);
    assert_eq!(
        bus.notices.lock().unwrap().len(),
        1,
        "resync republished old history"
    );
}

#[tokio::test]
async fn nonincreasing_step_sequence_is_dropped_within_an_incarnation() {
    let f = fixture();
    let (publisher, bus) = publisher(&f);
    let (_, parent) = begin(&f).await;
    f.host.push_raw(&step(&parent).to_string());
    idle(&f);
    f.observe(&owner().session_ref().unwrap()).await;
    publisher.flush_one(&bus).await;
    let notice = bus.notices.lock().unwrap()[0].clone();
    let mut hint: StepFinished = serde_json::from_str(&notice.body).unwrap();
    for seq in [hint.seq, 0] {
        hint.seq = seq;
        publisher.enqueue(Notice::step_finished(&hint, None, None).unwrap());
        publisher.flush_one(&bus).await;
    }
    assert_eq!(publisher.snapshot()["queued"], 0);
    assert_eq!(bus.notices.lock().unwrap().len(), 1);
    hint.log_incarnation = "another-lineage".into();
    let next = Notice::step_finished(&hint, None, None).unwrap();
    // An unrelated incarnation is not rejected by the prior incarnation's guard.
    publisher.enqueue(next);
    assert_eq!(publisher.snapshot()["queued"], 1);
}

#[tokio::test]
async fn recorded_failed_cancelled_and_interrupted_steps_are_content_free_hints() {
    for (error, cancelled, status) in [
        ("APIError", false, "failed"),
        ("MessageAbortedError", true, "cancelled"),
        ("MessageAbortedError", false, "interrupted"),
    ] {
        let f = fixture();
        let (publisher, bus) = publisher(&f);
        let (run_id, parent) = begin(&f).await;
        let key = owner().session_ref().unwrap();
        if cancelled {
            f.runner
                .store
                .write(&key, |tx| {
                    let mut run = tx.run_state::<RunRecord>(&run_id)?.unwrap();
                    run.cancel_requested = true;
                    tx.put_run_state(&run_id, &run)
                })
                .unwrap();
        }
        let mut row = step(&parent);
        row["info"]["error"] = json!({"name":error,"data":{"message":"private provider error"}});
        row["info"]["finish"] = json!("private finish text");
        row["info"]["tokens"] =
            json!({"input":0,"output":0,"reasoning":0,"cache":{"read":0,"write":0}});
        f.host.push_raw(&row.to_string());
        idle(&f);
        f.observe(&key).await;
        publisher.flush_one(&bus).await;
        let notices = bus.notices.lock().unwrap();
        assert_eq!(notices.len(), 1, "no hint for {status}");
        let hint: StepFinished = serde_json::from_str(&notices[0].body).unwrap();
        assert_eq!(hint.terminal_status, status);
        assert!(hint.input_tokens.is_none());
        assert!(hint.output_tokens.is_none());
        assert!(hint.finish_reason.is_none());
        assert!(!notices[0].body.contains("private"));
    }
}
