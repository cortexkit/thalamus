use super::*;
use crate::agent_streams::{
    door::{DoorError, Transport, PAYLOAD_CAP},
    frame::HEADER_LEN,
};
use std::sync::Mutex;

enum HaltAt {
    BeforeAdmit(u64),
    AfterAdmit(u64),
    BeforeCheck(u64),
}

struct CrashDoor {
    inner: Arc<StandInDoor>,
    halt: Mutex<Option<HaltAt>>,
    reached: tokio::sync::Notify,
}

#[async_trait::async_trait]
impl Transport for CrashDoor {
    async fn call(&self, method: &str, params: Value) -> Result<Value, DoorError> {
        let from = params["fromOffset"].as_u64();
        let stop = match *self.halt.lock().unwrap() {
            Some(HaltAt::BeforeAdmit(at)) if method == "session.admit" && from == Some(at) => {
                Some(false)
            }
            Some(HaltAt::AfterAdmit(at)) if method == "session.admit" && from == Some(at) => {
                Some(true)
            }
            Some(HaltAt::BeforeCheck(at)) if method == "session.offsets" => {
                let container = params["sessionRef"].as_str().unwrap();
                (self.inner.records(container).last().map(|(_, end)| *end) == Some(at))
                    .then_some(false)
            }
            _ => None,
        };
        if let Some(admit) = stop {
            if admit {
                self.inner.call(method, params).await.unwrap();
            }
            self.reached.notify_one();
            return std::future::pending().await;
        }
        self.inner.call(method, params).await
    }
}

enum Crash {
    First,
    Middle,
    Last,
    Ahead,
}

async fn crash_and_resume(crash: Crash, abort: bool) {
    let (mut f, binding, reference) = idle_export().await;
    let mut record = f.runner.session(&reference.r#ref).unwrap().unwrap();
    record.change.notes.push(
        serde_json::from_value(json!({
            "generation": 2, "run_id": "old-run", "after": "user", "form":"turn_system",
            "route": "openai", "at_ms": 5, "texts": ["x".repeat(2 * PAYLOAD_CAP + 71)]
        }))
        .unwrap(),
    );
    f.runner
        .store
        .write(&reference.r#ref, |tx| {
            tx.put_session(&record, f.runner.now())
        })
        .unwrap();

    let door = Arc::new(StandInDoor::new());
    let transport = Arc::new(CrashDoor {
        inner: door.clone(),
        halt: Mutex::new(None),
        reached: Default::default(),
    });
    let producer = start_stream(&f, transport.clone());
    wait_for_first_fill(&f, &producer, &reference).await;
    let container = producer::move_container(&reference.r#ref);
    // The session is idle, so prepare adds nothing to its harness history and its runner-state
    // frame starts where the first fill ended.
    let start = door.records(&container).last().unwrap().1;
    let expected = f.runner.move_snapshot_for_test(&reference.r#ref);
    let end = start + HEADER_LEN as u64 + expected.len() as u64;
    let first = start + PAYLOAD_CAP as u64;
    let middle = first + PAYLOAD_CAP as u64;
    assert!((middle + 1..middle + PAYLOAD_CAP as u64).contains(&end));
    let (halt, stored, admitted) = match crash {
        Crash::First => (HaltAt::BeforeAdmit(first), first, first),
        Crash::Middle => (HaltAt::BeforeAdmit(middle), middle, middle),
        Crash::Last => (HaltAt::BeforeCheck(end), end, end),
        Crash::Ahead => (HaltAt::AfterAdmit(first), first, middle),
    };
    *transport.halt.lock().unwrap() = Some(halt);
    let mut prepare = Box::pin(cut(&f.runner, "prepare", &reference));
    tokio::select! {
        reached = tokio::time::timeout(Duration::from_secs(30), transport.reached.notified()) => reached.unwrap(),
        result = &mut prepare => panic!("prepare answered before the simulated crash: {result:?}"),
    }
    drop(prepare);
    drop(producer);

    let store_end = f
        .store
        .with_read(|conn| {
            conn.query_row(
                "SELECT stream_end FROM harness_runner_move_stream WHERE session_ref=?1",
                [&reference.r#ref],
                |row| row.get::<_, i64>(0),
            )
        })
        .unwrap();
    assert_eq!(store_end as u64, stored);
    assert_eq!(door.records(&container).last().unwrap().1, admitted);
    assert!(Journal(f.store.clone())
        .unfinished(CUT, &reference.r#ref)
        .unwrap());
    f.restart();
    assert_send_refused(&f, &binding).await;
    let _resumed = start_stream(&f, door.clone());
    if abort {
        assert_eq!(
            cut(&f.runner, "abort", &reference).await.unwrap(),
            json!({})
        );
        f.runner.check_move_write(&reference.r#ref).unwrap();
    } else {
        // The retried prepare finishes the journaled frame instead of starting another.
        let reply = cut(&f.runner, "prepare", &reference).await.unwrap();
        assert_eq!(reply["items"][0]["endOffset"], end);
        assert_send_refused(&f, &binding).await;
        let reply = cut(&f.runner, "export", &reference).await.unwrap();
        assert_eq!(reply["items"][0]["endOffset"], end);
    }
    assert_state_frame(&door, &reference, end, &expected);
    assert_eq!(
        Door::new(door.clone())
            .offsets(&container)
            .await
            .unwrap()
            .durable_offset,
        end
    );
    assert_eq!(
        door.records(&container)
            .into_iter()
            .filter(|(at, _)| *at >= start)
            .collect::<Vec<_>>(),
        vec![(start, first), (first, middle), (middle, end)]
    );
    assert!(Journal(f.store.clone())
        .prefix(CUT, &reference.r#ref)
        .unwrap()
        .is_none());
}

#[tokio::test]
async fn prepare_resumes_its_runner_state_after_first_middle_and_last_chunks() {
    for crash in [Crash::First, Crash::Middle, Crash::Last] {
        crash_and_resume(crash, false).await;
    }
}

#[tokio::test]
async fn prepare_reconciles_engram_one_chunk_ahead_of_its_journaled_cursor() {
    crash_and_resume(Crash::Ahead, false).await;
}

#[tokio::test]
async fn abort_completes_an_interrupted_runner_state_frame_before_thawing() {
    crash_and_resume(Crash::Middle, true).await;
}
