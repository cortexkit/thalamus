//! Pi journal rows read through Pi's entry codec when a Pi head's batches and resyncs
//! are stored: when each row was written, whether a reply is finished, and when a reply
//! ended the model's loop.
use crate::bridge::shim_v4::{Batch, Message, WindowIngest};
use crate::runner::*;

/// 2026-10-31T10:00:00Z, in milliseconds since the epoch.
const TEN_O_CLOCK: u64 = 1_793_440_800_000;

/// The runner's clock, far before any Pi row's time.
const NOW: u64 = 1_000_000;

struct Rig {
    _dir: tempfile::TempDir,
    runner: Arc<Runner>,
    reference: String,
}

impl Rig {
    /// A Pi head with an empty line, on a runner whose clock reads [`NOW`].
    async fn new() -> Self {
        // A session admitted by a send, moved onto a Pi head in its own store.
        let template = stand_in::fixture();
        template
            .call(
                &stand_in::owner(),
                "session.send",
                json!({"prompt":"seed", "send_id":"pi-rows-template"}),
            )
            .await
            .unwrap();
        let mut record = template
            .runner
            .session(&stand_in::owner().session_ref().unwrap())
            .unwrap()
            .unwrap();
        let mut binding = stand_in::owner();
        binding.identity.harness = "pi".into();
        binding.identity.session = "pi-rows".into();
        let reference = binding.session_ref().unwrap();
        record.harness = "pi".into();
        record.session = "pi-rows".into();
        record.key = "pi-rows-head".into();
        record.launch.session_ref = reference.clone();
        let handle = record.host.as_mut().unwrap();
        handle.id = thalamus_harness::contract::SessionId("pi-rows".into());
        handle.host.harness = thalamus_harness::contract::HarnessIdentity::Pi;
        handle.native_id = thalamus_harness::contract::NativeSessionId("pi-rows".into());
        record.head = true;
        record.hosted_since = Some(NOW);
        record.compaction = None;
        drop(template);
        let dir = tempfile::tempdir().unwrap();
        let (store, ledger) = crate::tests::open(&dir.path().join("pi.db"));
        let host = Arc::new(crate::pi_head::PiHeadHost::new(ledger.clone()).unwrap());
        let runner = Runner::with_hosts_and_clock(
            store.clone(),
            crate::high_water::test_handle(&store),
            ledger,
            BTreeMap::from([("pi".into(), host.clone() as Arc<dyn host::Host>)]),
            None,
            Arc::new(|| NOW),
        )
        .unwrap();
        runner
            .store
            .write(&reference, |tx| tx.put_session(&record, NOW))
            .unwrap();
        host.attach(
            &record.key,
            &reference,
            thalamus_harness::contract::SessionId("pi-rows".into()),
            crate::pi_head::Model {
                model: crate::management::OpenModel {
                    provider: "p".into(),
                    id: "m".into(),
                },
                context_window: 200_000,
                max_output_tokens: Some(4096),
            },
        )
        .unwrap();
        Self {
            _dir: dir,
            runner,
            reference,
        }
    }

    /// Send `rows` as one batch, or as one final resync when `resync` is set, and return
    /// the ids the runner stored, in order.
    async fn send(&self, rows: &[Value], resync: bool) -> Vec<String> {
        let lineage = self
            .runner
            .session(&self.reference)
            .unwrap()
            .unwrap()
            .lineage;
        let ack = self
            .runner
            .batch(
                &self.reference,
                Batch {
                    lineage,
                    base: None,
                    steps: vec![],
                    refusal: None,
                    resync: resync.then(|| {
                        json!({"id": uuid::Uuid::new_v4().to_string(),
                            "reason": "cursor_not_found", "offset": 0, "final": true,
                            "native": true})
                    }),
                    messages: rows
                        .iter()
                        .map(|row| Message {
                            mid: row["id"].as_str().unwrap().into(),
                            live: false,
                            point_read: false,
                            tag_rendered: Some(false),
                            digest: store::transcript::digest(row),
                            edit: None,
                            tags: vec![],
                            message: row.clone(),
                        })
                        .collect(),
                },
            )
            .await
            .unwrap_or_else(|refusal| panic!("the batch was refused: {refusal}"));
        ack.assigned.iter().map(|a| a.mid.clone()).collect()
    }

    /// The stored entry `mid` on the session's current line.
    fn entry(&self, mid: &str) -> store::entries::Entry {
        let lineage = self
            .runner
            .session(&self.reference)
            .unwrap()
            .unwrap()
            .lineage;
        self.runner
            .store
            .snapshot(&self.reference, |tx| tx.entry_index_by_mid(&lineage, mid))
            .unwrap()
            .unwrap_or_else(|| panic!("{mid} isn't stored"))
    }
}

/// A Pi message entry written `second` seconds after ten o'clock. An assistant reply is
/// finished when `stop` names how its step ended, and still being written without one.
fn row(id: &str, role: &str, second: u32, stop: Option<&str>) -> Value {
    let mut message = json!({"role": role, "content": [{"type": "text", "text": id}]});
    if let Some(stop) = stop {
        message["stopReason"] = json!(stop);
    }
    json!({"type": "message", "id": id, "parentId": null,
        "timestamp": format!("2026-10-31T10:00:{second:02}.000Z"), "message": message})
}

/// A Pi row is stored as written when Pi wrote it, the time its own `timestamp` names,
/// not when the runner received it.
#[tokio::test]
async fn a_pi_row_is_stored_at_the_time_pi_wrote_it() {
    let rig = Rig::new().await;
    assert_eq!(rig.send(&[row("u1", "user", 1, None)], false).await, ["u1"]);
    assert_eq!(rig.entry("u1").written_at, TEN_O_CLOCK + 1000);
}

/// On a Pi head, a turn the person types after the model's reply ended its loop starts a
/// run of its own; it doesn't join the run the earlier turn started.
#[tokio::test]
async fn a_turn_typed_after_a_pi_reply_ended_the_loop_starts_a_new_run() {
    let rig = Rig::new().await;
    let rows = [
        row("u1", "user", 1, None),
        row("a1", "assistant", 2, Some("stop")),
        row("u2", "user", 3, None),
    ];
    assert_eq!(rig.send(&rows, false).await, ["u1", "a1", "u2"]);
    let first = rig.entry("u1").run_id.expect("u1 started a run");
    let second = rig.entry("u2").run_id.expect("u2 has a run");
    assert_ne!(first, second, "the second turn joined the first turn's run");
}

/// A Pi resync stores the rows up to the first reply Pi is still writing. That reply
/// waits for a batch that has it finished.
#[tokio::test]
async fn a_pi_resync_stops_before_an_unfinished_reply() {
    let rig = Rig::new().await;
    rig.send(&[row("u1", "user", 1, None)], false).await;
    let rows = [
        row("u1", "user", 1, None),
        row("a1", "assistant", 2, Some("stop")),
        row("u2", "user", 3, None),
        row("a2", "assistant", 4, None),
    ];
    assert_eq!(rig.send(&rows, true).await, ["u1", "a1", "u2"]);
    let unfinished = rig
        .runner
        .store
        .snapshot(&rig.reference, |tx| tx.message_assignment("a2"))
        .unwrap();
    assert!(
        unfinished.is_none(),
        "the reply Pi is still writing was stored"
    );
}

/// A Pi resync stores each row at the time Pi wrote it, as a batch does.
#[tokio::test]
async fn a_pi_resync_stores_each_row_at_the_time_pi_wrote_it() {
    let rig = Rig::new().await;
    rig.send(&[row("u1", "user", 1, None)], false).await;
    let rows = [
        row("u1", "user", 1, None),
        row("a1", "assistant", 2, Some("stop")),
        row("u2", "user", 3, None),
    ];
    assert_eq!(rig.send(&rows, true).await, ["u1", "a1", "u2"]);
    for (mid, second) in [("u1", 1), ("a1", 2), ("u2", 3)] {
        assert_eq!(
            rig.entry(mid).written_at,
            TEN_O_CLOCK + second * 1000,
            "{mid}"
        );
    }
}
