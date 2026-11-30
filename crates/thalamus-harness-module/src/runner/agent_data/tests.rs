use super::*;
use crate::{
    agent_streams::{door::Door, round_trip::FileHosts, stand_in::StandInDoor, Pacing},
    runner::{
        stand_in::{fixture, owner, Fixture},
        store::harness_content::ContentLocator,
        tests::send,
    },
};
use serde_json::json;
use std::sync::Arc;

const CUT: &str = "0123456789abcdef0123456789abcdef";

#[derive(Clone, Copy, PartialEq, Eq)]
pub(in crate::runner) enum GateEdge {
    PrepareWaiting,
    PrepareChecked,
    WriterWaiting,
}

type Hook = (GateEdge, Box<dyn FnOnce()>);
thread_local! {
    static GATE_EDGE: std::cell::RefCell<Option<Hook>> = const { std::cell::RefCell::new(None) };
}

pub(in crate::runner) fn at_gate_edge(edge: GateEdge) {
    let hook = GATE_EDGE.with_borrow_mut(|hook| {
        hook.as_ref()
            .is_some_and(|(at, _)| *at == edge)
            .then(|| hook.take())
            .flatten()
    });
    if let Some((_, run)) = hook {
        run();
    }
}

fn on_gate_edge(edge: GateEdge, run: impl FnOnce() + 'static) {
    GATE_EDGE.with_borrow_mut(|hook| assert!(hook.replace((edge, Box::new(run))).is_none()));
}

fn request(op: &str, refs: &[Ref]) -> Request {
    let params = if op == "busy" {
        json!({"refs":refs})
    } else {
        json!({"refs":refs,"cutId":CUT})
    };
    Request::decode(&format!("agent_data.{op}"), &params).unwrap()
}

fn prepare_request(reference: &Ref) -> CutRequest {
    let Request::Prepare(request) = request("prepare", std::slice::from_ref(reference)) else {
        unreachable!("prepare request")
    };
    request
}

#[tokio::test]
async fn writer_first_prepare_sees_committed_work_and_other_activity_stays_open() {
    let (f, _, reference) = idle().await;
    let (holding, held) = std::sync::mpsc::channel();
    let (unblock, blocked) = std::sync::mpsc::channel();
    let (waiting, waited) = std::sync::mpsc::channel();
    std::thread::scope(|scope| {
        let runner = &f.runner;
        let key = reference.r#ref.as_str();
        let write = scope.spawn(move || {
            runner.store.write(key, |tx| {
                let mut sends: Vec<crate::runner::SendRecord> = tx.sends()?;
                assert_eq!(sends.len(), 1);
                let mut send = sends.pop().expect("the fixture sent one prompt");
                send.state = crate::runner::SendState::Accepted;
                send.delivered = None;
                holding.send(()).unwrap();
                blocked.recv().unwrap();
                tx.put_send(&send.send_id, &send)
            })
        });
        held.recv().unwrap();

        let req = prepare_request(&reference);
        let prepare = scope.spawn(move || {
            on_gate_edge(GateEdge::PrepareWaiting, move || waiting.send(()).unwrap());
            runner.freeze_move_sessions(&req)
        });
        waited.recv().unwrap();
        // A separate session can enter and leave while SQLite's writer is occupied.
        drop(runner.move_activity("unrelated", Work::Write).unwrap());
        unblock.send(()).unwrap();
        write.join().unwrap().unwrap();
        let refused = prepare.join().unwrap().unwrap_err();
        assert_eq!(refused.code.as_str(), "busy");
        assert_eq!(
            refused.detail.unwrap()["refs"][0]["reason_code"],
            "send_queued"
        );
        assert!(!runner.store.cuts.gate.has_freezes());
    });
}

#[tokio::test]
async fn prepare_first_refuses_a_queued_writer_before_its_callback_runs() {
    let (f, _, reference) = idle().await;
    let (holding, held) = std::sync::mpsc::channel();
    let (unblock, blocked) = std::sync::mpsc::channel();
    let (waiting, waited) = std::sync::mpsc::channel();
    std::thread::scope(|scope| {
        let runner = &f.runner;
        let req = prepare_request(&reference);
        let prepare = scope.spawn(move || {
            on_gate_edge(GateEdge::PrepareChecked, move || {
                holding.send(()).unwrap();
                blocked.recv().unwrap();
            });
            runner.freeze_move_sessions(&req)
        });
        held.recv().unwrap();
        assert!(
            runner.check_move_write(&reference.r#ref).is_ok(),
            "admission is not frozen yet"
        );
        let key = reference.r#ref.as_str();
        let write = scope.spawn(move || {
            on_gate_edge(GateEdge::WriterWaiting, move || waiting.send(()).unwrap());
            runner
                .store
                .write::<()>(key, |_| panic!("a queued writer ran after prepare"))
        });
        waited.recv().unwrap();
        unblock.send(()).unwrap();
        prepare.join().unwrap().unwrap();
        assert_eq!(
            Refusal::from(write.join().unwrap().unwrap_err()).code,
            "session_moving"
        );
    });
}

#[tokio::test]
async fn a_rolled_back_freeze_reopens_admission() {
    let (f, _, reference) = idle().await;
    f.store
        .with_conn_fenced(|tx| {
            tx.execute_batch(
                "CREATE TRIGGER test_fail_freeze BEFORE INSERT ON runner_move_freeze
         BEGIN SELECT RAISE(ABORT, 'no freeze row'); END;",
            )
        })
        .unwrap();
    let refusal = f
        .runner
        .freeze_move_sessions(&prepare_request(&reference))
        .unwrap_err();
    assert_eq!(refusal.code.as_str(), "unavailable");
    assert!(!f.runner.store.cuts.gate.has_freezes());
    assert_eq!(
        cut(&f.runner, "status", &reference).await.unwrap(),
        json!({"step":"none"})
    );
    f.runner.store.write(&reference.r#ref, |_| Ok(())).unwrap();
}

#[tokio::test]
async fn an_open_idle_watch_does_not_block_prepare() {
    let (f, binding, reference) = idle().await;
    let _producer = stream(&f, &Arc::new(StandInDoor::new()));
    let mut watch = f
        .runner
        .subscribe(&binding, &json!({"from":"start"}))
        .await
        .unwrap();
    while !f.runner.poll(&mut watch).unwrap().is_empty() {}
    let mut waiting = Box::pin(f.runner.next_events(&mut watch));
    assert!(futures_util::poll!(&mut waiting).is_pending());
    assert_eq!(
        cut(&f.runner, "prepare", &reference).await.unwrap()["items"][0]["frozen"],
        true
    );
    assert!(futures_util::poll!(&mut waiting).is_pending());
    cut(&f.runner, "abort", &reference).await.unwrap();
}

async fn start() -> (Fixture, Binding, Ref) {
    let f = fixture();
    let binding = owner();
    let reference = binding.session_ref().unwrap();
    Box::pin(f.call(&binding, ops::SESSION_SEND, send("First turn", "first")))
        .await
        .unwrap();
    f.handover_finished(&reference).await;
    let mut record = f.runner.session(&reference).unwrap().unwrap();
    record.launch.agent = Some("move-test-head".into());
    f.runner
        .store
        .write(&reference, |tx| tx.put_session(&record, f.runner.now()))
        .unwrap();
    (f, binding, Ref::new("opencode2-session", reference))
}

async fn idle() -> (Fixture, Binding, Ref) {
    let (f, binding, reference) = start().await;
    f.host.answer(&f.host.only(), "Hello");
    f.observe(&reference.r#ref).await;
    let file = f._dir.path().join("stream-test.jsonl");
    std::fs::write(&file, b"{\"a\":1}\n").unwrap();
    let mut record = f.runner.session(&reference.r#ref).unwrap().unwrap();
    record.content = Some(ContentLocator::Pi {
        file,
        session: record.session.clone(),
    });
    f.runner
        .store
        .write(&reference.r#ref, |tx| {
            tx.put_session(&record, f.runner.now())
        })
        .unwrap();
    (f, binding, reference)
}

fn stream(f: &Fixture, door: &Arc<StandInDoor>) -> agent_streams::Producer {
    let producer = producer::spawn(producer::Parts {
        store: f.store.clone(),
        door: door.clone(),
        heads: Arc::new(producer::RunnerHeads::new(f.store.clone(), &f.runner)),
        hosts: Arc::new(FileHosts("fixture".into())),
        pacing: Pacing::default(),
        restored: false,
        stops: Arc::new(|_| {}),
    })
    .unwrap();
    f.runner.set_move_cover(producer.cover.clone());
    producer
}

async fn cut(runner: &Runner, op: &str, reference: &Ref) -> Result<Value, ErrorBody> {
    runner
        .agent_data(request(op, std::slice::from_ref(reference)))
        .await
}

async fn assert_send_refused(f: &Fixture, binding: &Binding) {
    let refusal = Box::pin(f.call(
        binding,
        ops::SESSION_SEND,
        send("Cannot be written", "frozen"),
    ))
    .await
    .unwrap_err();
    assert_eq!(refusal.code, "session_moving");
    assert_eq!(refusal.detail.unwrap(), json!({"cutId": CUT}));
}

#[tokio::test]
async fn freeze_backstops_runner_ledger_compaction_shim_and_tag_writers() {
    let (f, binding, reference) = idle().await;
    let door = Arc::new(StandInDoor::new());
    let _producer = stream(&f, &door);
    cut(&f.runner, "prepare", &reference).await.unwrap();
    let record = f.runner.session(&reference.r#ref).unwrap().unwrap();
    let runner_writer = f.runner.store.write(&reference.r#ref, |_| Ok(()));
    assert_eq!(
        Refusal::from(runner_writer.unwrap_err()).code,
        "session_moving"
    );
    for (table, key, addressed_as) in [
        ("harness_delivery", "session", &record.session),
        ("harness_adapter_checkpoint", "session", &record.session),
        ("harness_shim_cursor", "session", &record.session),
        ("runner_compaction_session", "session_ref", &reference.r#ref),
        ("harness_runner_window_tag", "session_ref", &reference.r#ref),
        ("harness_runner_tool_call", "session_ref", &reference.r#ref),
    ] {
        assert_ne!(addressed_as, "");
        // A bypass writer need not have an existing row. Its attempted first insert
        // must be blocked by the move fence, not by a later table constraint.
        let attempted = f.store.with_conn_fenced(|tx| {
            tx.execute(
                &format!("INSERT INTO {table} ({key}) VALUES (?1)"),
                [addressed_as],
            )
        });
        assert!(
            attempted
                .unwrap_err()
                .to_string()
                .contains("session_moving"),
            "{table}"
        );
    }
    let view = br#"{"method":"session.apply_view","params":{}}"#;
    assert_eq!(
        Box::pin(f.runner.dispatch(&binding, view))
            .await
            .unwrap_err()
            .code,
        "session_moving"
    );
    std::fs::remove_file(f._dir.path().join("stream-test.jsonl")).unwrap();
    let restorer = agent_streams::Restorer::new(f.store.clone(), door, &f.runner, None).unwrap();
    let refused = restorer
        .run(agent_streams::RestoreRequest {
            dry_run: false,
            sessions: Some(vec![reference.r#ref.clone()]),
        })
        .await
        .unwrap();
    assert_eq!(refused["sessions"][0]["refused"]["code"], "session_moving");
    cut(&f.runner, "abort", &reference).await.unwrap();
    let triggers = f
        .store
        .with_read(|conn| {
            conn.query_row(
                "SELECT COUNT(*) FROM sqlite_schema WHERE name GLOB 'runner_move_block_*'",
                [],
                |r| r.get::<_, i64>(0),
            )
        })
        .unwrap();
    assert_eq!(triggers, 0);
}

#[tokio::test]
async fn busy_names_compaction_and_tool_requests_in_flight() {
    let (f, _, reference) = idle().await;
    for (work, code) in [
        (Work::Compaction, "compaction_wait"),
        (Work::Tool, "tool_call_in_flight"),
    ] {
        let activity = f.runner.move_activity(&reference.r#ref, work).unwrap();
        let busy = cut(&f.runner, "busy", &reference).await.unwrap();
        assert_eq!(busy["refs"][0]["reason_code"], code);
        drop(activity);
    }
    assert_eq!(
        cut(&f.runner, "busy", &reference).await.unwrap(),
        json!({"refs":[{"state":"idle"}]})
    );
}

#[tokio::test]
async fn prepared_freeze_survives_restart_replays_and_abort_reopens() {
    let (mut f, binding, reference) = idle().await;
    let door = Arc::new(StandInDoor::new());
    let producer = stream(&f, &door);
    let first = cut(&f.runner, "prepare", &reference).await.unwrap();
    let reply: PrepareReply = serde_json::from_value(first.clone()).unwrap();
    let item = &reply.items[0];
    assert!(item.frozen && reply.external.is_empty());
    assert_eq!(item.session_ref, binding.session_ref().unwrap());
    let actual = Door::new(door.clone())
        .digest(&producer::move_container(&reference.r#ref), None)
        .await
        .unwrap();
    assert_eq!(
        (item.end_offset, item.digest.as_str()),
        (actual.end, actual.digest.as_str())
    );
    assert_send_refused(&f, &binding).await;

    drop(producer);
    f.restart();
    assert_send_refused(&f, &binding).await;
    assert_eq!(
        cut(&f.runner, "status", &reference).await.unwrap(),
        json!({"step":"prepared"})
    );
    assert_eq!(cut(&f.runner, "prepare", &reference).await.unwrap(), first);
    let different = f
        .runner
        .agent_data(request("prepare", &[]))
        .await
        .unwrap_err();
    assert_eq!(different.code.as_str(), "id_reused");
    let mismatch = f
        .runner
        .agent_data(request("abort", &[]))
        .await
        .unwrap_err();
    assert_eq!(mismatch.code.as_str(), "invalid_state");
    assert_eq!(
        mismatch.detail.unwrap(),
        json!({"step":"prepared","refs":[reference.clone()]})
    );
    for _ in 0..2 {
        assert_eq!(
            cut(&f.runner, "abort", &reference).await.unwrap(),
            json!({})
        );
    }
    assert_eq!(
        cut(&f.runner, "status", &reference).await.unwrap(),
        json!({"step":"aborted"})
    );
    assert_eq!(cut(&f.runner, "prepare", &reference).await.unwrap(), first);
    Box::pin(f.call(&binding, ops::SESSION_SEND, send("After abort", "unfrozen")))
        .await
        .unwrap();
}

#[tokio::test]
async fn prepare_refuses_active_run_and_queued_send_without_freezing() {
    let (f, binding, reference) = start().await;
    let busy = cut(&f.runner, "busy", &reference).await.unwrap();
    assert_eq!(busy["refs"][0]["reason_code"], "run_active");
    let refused = cut(&f.runner, "prepare", &reference).await.unwrap_err();
    assert_eq!(refused.code.as_str(), "busy");
    assert_eq!(refused.detail.unwrap()["refs"][0]["ref"], reference.r#ref);
    assert!(!f.runner.store.cuts.gate.has_freezes());
    f.host.answer(&f.host.only(), "Settled");
    f.observe(&reference.r#ref).await;

    // At acceptance an ordered send has no run. Hold the send there so observation
    // cannot turn the queued send into a pending run before we ask about it.
    let (started, entered) = tokio::sync::oneshot::channel();
    let runner = f.runner.clone();
    let enqueue = tokio::spawn(super::super::send::SEND_RECORDED_BARRIER.scope(
        std::cell::RefCell::new(Some(started)),
        async move {
            let mut queued = send("Waiting in the queue", "queued");
            queued["delivery"] = json!(["idle_start"]);
            Box::pin(runner.send(&binding, queued)).await
        },
    ));
    tokio::time::timeout(Duration::from_secs(2), entered)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        cut(&f.runner, "busy", &reference).await.unwrap()["refs"][0]["reason_code"],
        "send_queued"
    );
    let refused = cut(&f.runner, "prepare", &reference).await.unwrap_err();
    assert_eq!(
        refused.detail.unwrap()["refs"][0]["reason_code"],
        "send_queued"
    );
    assert!(!f.runner.store.cuts.gate.has_freezes());
    enqueue.abort();
    assert!(enqueue.await.unwrap_err().is_cancelled());
}

#[tokio::test]
async fn refused_cover_reopens_but_a_lost_reply_keeps_the_pending_freeze() {
    let (mut f, binding, reference) = idle().await;
    let door = Arc::new(StandInDoor::new());
    door.refuse_next("session.cover", "unavailable", json!({}));
    let producer = stream(&f, &door);
    let refusal = cut(&f.runner, "prepare", &reference).await.unwrap_err();
    assert_eq!(refusal.code.as_str(), "unavailable");
    assert!(!f.runner.store.cuts.gate.has_freezes());
    assert_eq!(
        cut(&f.runner, "status", &reference).await.unwrap(),
        json!({"step":"none"})
    );

    door.stall("session.cover");
    let runner = f.runner.clone();
    let req = request("prepare", std::slice::from_ref(&reference));
    let work = tokio::spawn(async move { runner.agent_data(req).await });
    tokio::time::timeout(Duration::from_secs(5), async {
        while door.held() == 0 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    work.abort();
    assert!(work.await.unwrap_err().is_cancelled());
    drop(producer);
    f.restart();
    assert_send_refused(&f, &binding).await;
    assert_eq!(
        cut(&f.runner, "status", &reference).await.unwrap(),
        json!({"step":"none"})
    );
    door.release("session.cover");
    let _producer = stream(&f, &door);
    assert_eq!(
        cut(&f.runner, "prepare", &reference).await.unwrap()["items"][0]["frozen"],
        true
    );
}
