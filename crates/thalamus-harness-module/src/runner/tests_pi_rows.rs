//! A Pi head on the module. Pi journal rows read through Pi's entry codec when its
//! batches and resyncs are stored: when each row was written, whether a reply is
//! finished, and when a reply ended the model's loop. A send that waits for a tool
//! result, taken back or replaced while it waits and once a model request carried it
//! with that result. And the reads from the harness that an observation pass, a model
//! request's landing, `run.tool_calls` and a rewrite of the history make with the
//! session's lock released.
use crate::bridge::shim_v4::{Batch, Message, WindowIngest};
use crate::runner::*;

/// 2026-10-31T10:00:00Z, in milliseconds since the epoch.
const TEN_O_CLOCK: u64 = 1_793_440_800_000;

/// The runner's clock, far before any Pi row's time.
const NOW: u64 = 1_000_000;

struct Rig {
    _dir: tempfile::TempDir,
    runner: Arc<Runner>,
    binding: Binding,
    reference: String,
}

impl Rig {
    /// A Pi head with an empty line, on a runner whose clock reads [`NOW`].
    async fn new() -> Self {
        Self::named("pi-rows").await
    }

    /// [`Self::new`], with its own session id, for a test whose session must not be
    /// shared with the other tests in this file running at the same time.
    async fn named(session: &str) -> Self {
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
        binding.identity.session = session.into();
        let reference = binding.session_ref().unwrap();
        record.harness = "pi".into();
        record.session = session.into();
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
            binding,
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

    async fn call(&self, method: &str, params: Value) -> Result<Value, Refusal> {
        let body = serde_json::to_vec(&json!({"method": method, "params": params})).unwrap();
        let reply = self.runner.dispatch(&self.binding, &body).await?;
        Ok(serde_json::from_str(&reply).unwrap())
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

/// A reply with no stop reason that Pi went on past isn't one Pi is still writing (a reply
/// moved in from another harness carries none): a resync stores it and every entry after
/// it, not the history before it alone.
#[tokio::test]
async fn a_pi_resync_keeps_entries_after_a_reply_with_no_stop_reason() {
    let rig = Rig::new().await;
    rig.send(&[row("u1", "user", 1, None)], false).await;
    let rows = [
        row("u1", "user", 1, None),
        row("a1", "assistant", 2, None),
        row("u2", "user", 3, None),
        row("a2", "assistant", 4, Some("stop")),
    ];
    assert_eq!(rig.send(&rows, true).await, ["u1", "a1", "u2", "a2"]);
}

/// A resync whose rows are the stored line, entry for entry, changes nothing: the line
/// stays. A reply is compared by the digest of its served form, which drops the tag the
/// model echoed. Compared byte for byte with Pi's row instead, every line holding such a
/// reply looked changed, so an identical resync rewrote the whole line under a new id.
#[tokio::test]
async fn a_pi_resync_identical_to_the_line_changes_nothing() {
    let rig = Rig::new().await;
    // A session whose requests render tag numbers serves its replies with the echoed
    // tags cleaned off, as a Pi session with a compaction provider does.
    let mut record = rig.runner.session(&rig.reference).unwrap().unwrap();
    record.render_tags = true;
    rig.runner
        .store
        .write(&rig.reference, |tx| tx.put_session(&record, NOW))
        .unwrap();
    let mut reply = row("a1", "assistant", 2, Some("stop"));
    reply["message"]["content"][0]["text"] = json!("§12§ the answer");
    let rows = [
        row("u1", "user", 1, None),
        reply,
        row("u2", "user", 3, None),
    ];
    rig.send(&rows, false).await;
    let lineage = |rig: &Rig| rig.runner.session(&rig.reference).unwrap().unwrap().lineage;
    let before = lineage(&rig);
    assert_eq!(rig.send(&rows, true).await, ["u1", "a1", "u2"]);
    assert_eq!(
        lineage(&rig),
        before,
        "an identical resync replaced the line"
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

/// A Pi resync with no unfinished message to ask Pi about is stored even while another
/// operation waits for the session's lock to change the session. Had the resync released
/// the lock before storing, that operation would take it, and the resync would be
/// discarded as stale; on a long history a resync holds the lock for seconds, so
/// something always waits, and the extension would send the same resync again without
/// end.
#[tokio::test]
async fn a_pi_resync_is_stored_while_another_operation_waits_to_change_the_session() {
    let rig = Arc::new(Rig::named("pi-rows-resync-waiter").await);
    rig.send(&[row("u1", "user", 1, None)], false).await;
    let rows = vec![
        row("u1", "user", 1, None),
        row("a1", "assistant", 2, Some("stop")),
        row("u2", "user", 3, None),
    ];
    // The session's lock is fair: holding it here queues the resync, then the operation
    // that changes the session, in that order.
    let held = rig.runner.lock(&rig.reference).await;
    let resync = {
        let rig = rig.clone();
        tokio::spawn(async move { rig.send(&rows, true).await })
    };
    for _ in 0..50 {
        tokio::task::yield_now().await;
    }
    let changer = {
        let (runner, reference) = (rig.runner.clone(), rig.reference.clone());
        tokio::spawn(async move {
            let _guard = runner.lock(&reference).await;
            runner
                .store
                .write(&reference, |tx| {
                    let (_, mut transport) = tx.transport()?;
                    transport["changed_by_test"] = json!(true);
                    tx.put_transport(&transport).map(|_| ())
                })
                .unwrap();
        })
    };
    for _ in 0..50 {
        tokio::task::yield_now().await;
    }
    drop(held);
    assert_eq!(
        resync.await.expect("the resync was refused"),
        ["u1", "a1", "u2"]
    );
    changer.await.unwrap();
}

/// A send that waits for the run's next tool result, under dedupe key `k`, with the
/// window state built once it waits, as the extension's bridge builds it. Returns its
/// key: the runner keys each send it admits by its sender too.
async fn waiting_for_a_result(rig: &Rig, send_id: &str) -> String {
    rig.call(
        "session.send",
        json!({"prompt": format!("{send_id} says"), "send_id": send_id,
            "delivery": ["tool_result"], "dedupe_key": "k"}),
    )
    .await
    .unwrap_or_else(|refusal| panic!("{send_id} was refused: {refusal:?}"));
    rig.runner.open(&rig.reference).await.unwrap();
    json!(["prefrontal-core", send_id]).to_string()
}

fn send_record(rig: &Rig, key: &str) -> SendRecord {
    rig.runner
        .store
        .read(&rig.reference, |tx| tx.send(key))
        .unwrap()
        .unwrap_or_else(|| panic!("no send {key}"))
}

/// Take back send `key` through the runner's `session.retract` handler, called directly:
/// a Pi head doesn't serve that op, so no Pi client reaches it today, and these calls
/// only guard the handler for a host that does.
async fn retract(rig: &Rig, key: &str) -> Value {
    tokio::time::timeout(
        std::time::Duration::from_secs(5),
        rig.runner
            .retract(&rig.binding, &json!({"submission_id": key})),
    )
    .await
    .expect("the retraction waited for an acknowledgement no host sends")
    .unwrap()
}

/// A person's turn the model is answering with a call to `read` (`call_1`), whose result
/// Pi has stored: the run is active, and its next model request carries that result.
async fn running_with_a_result(rig: &Rig) {
    let mut asked = row("a1", "assistant", 2, Some("toolUse"));
    asked["message"]["content"] = json!([{"type": "toolCall", "id": "call_1", "name": "read",
        "arguments": {}}]);
    let result = json!({"type": "message", "id": "r1", "parentId": "a1",
        "timestamp": "2026-10-31T10:00:03.000Z",
        "message": {"role": "toolResult", "toolCallId": "call_1", "toolName": "read",
            "content": [{"type": "text", "text": "read"}], "isError": false}});
    rig.send(&[row("u1", "user", 1, None), asked, result], false)
        .await;
}

/// A send waiting for a tool result is taken back at once: no host acknowledges a
/// withdrawal, so the runner never waits for one. A Pi head serves no `session.retract`,
/// so this guards the handler only (see [`retract`]).
#[tokio::test]
async fn a_send_waiting_for_a_tool_result_is_taken_back_at_once() {
    let rig = Rig::new().await;
    running_with_a_result(&rig).await;
    let waiting = waiting_for_a_result(&rig, "later").await;
    assert_eq!(retract(&rig, &waiting).await, json!("retracted"));
    assert_eq!(send_record(&rig, &waiting).state, SendState::Retracted);
}

/// A send waiting for a tool result is replaced by its sender's next send under the
/// same dedupe key.
#[tokio::test]
async fn a_send_waiting_for_a_tool_result_is_replaced_by_its_senders_next() {
    let rig = Rig::new().await;
    running_with_a_result(&rig).await;
    let first = waiting_for_a_result(&rig, "first").await;
    let second = waiting_for_a_result(&rig, "second").await;
    assert_eq!(send_record(&rig, &first).state, SendState::Superseded);
    assert_eq!(send_record(&rig, &second).state, SendState::Accepted);
}

/// A send that rode a tool result the model was sent stays delivered: a later send under
/// its dedupe key doesn't replace it, and taking it back (the handler alone, as a Pi
/// head serves no `session.retract`) answers that it started.
#[tokio::test]
async fn a_send_that_rode_a_tool_result_stays_delivered() {
    let rig = Rig::new().await;
    running_with_a_result(&rig).await;
    let rode = waiting_for_a_result(&rig, "rode").await;
    // The model request carrying `call_1`'s result carries the send, and the step's
    // answer names it.
    rig.runner
        .land_request_rides(&rig.reference, None)
        .await
        .unwrap();
    let plan = rig.runner.request_ride_plan(&rig.reference).unwrap();
    assert!(
        serde_json::to_string(&plan).unwrap().contains("rode says"),
        "the send didn't ride: {plan:?}"
    );
    let delivered = send_record(&rig, &rode)
        .delivered
        .expect("the ride is recorded");
    assert!(delivered.is_delivered(), "{delivered:?}");
    waiting_for_a_result(&rig, "next").await;
    let after = send_record(&rig, &rode);
    assert_eq!(after.state, SendState::Accepted);
    assert_eq!(after.delivered, Some(delivered));
    assert_eq!(retract(&rig, &rode).await, json!("already_started"));
}

/// A stand-in for a Pi head's journal, serving the rows it holds by id. Once [`Self::block`]
/// is called, each read that awaits it waits until [`Self::release`], as a harness store
/// that is slow to answer, or an OpenCode 2 server that doesn't answer, would make it wait.
struct SlowJournal {
    rows: std::sync::Mutex<std::collections::HashMap<String, Value>>,
    blocking: std::sync::atomic::AtomicBool,
    /// Signalled when a read starts waiting.
    entered: Arc<tokio::sync::Notify>,
    /// Closed once the waiting reads may answer.
    released: Arc<tokio::sync::Semaphore>,
}

impl SlowJournal {
    fn new() -> Self {
        Self {
            rows: Default::default(),
            blocking: Default::default(),
            entered: Default::default(),
            released: Arc::new(tokio::sync::Semaphore::new(0)),
        }
    }

    fn block(&self) {
        self.blocking
            .store(true, std::sync::atomic::Ordering::SeqCst);
    }

    fn release(&self) {
        self.released.close();
    }

    fn served(&self, mids: &[&str]) -> std::collections::HashMap<String, Value> {
        let rows = self.rows.lock().unwrap();
        mids.iter()
            .filter_map(|mid| Some(((*mid).to_owned(), rows.get(*mid)?.clone())))
            .collect()
    }
}

impl store::harness_content::HarnessContent for SlowJournal {
    fn messages(&self, mids: &[&str]) -> Result<std::collections::HashMap<String, Value>, String> {
        Ok(self.served(mids))
    }

    fn messages_later(
        &self,
        mids: Vec<String>,
    ) -> futures_util::future::BoxFuture<
        'static,
        Result<std::collections::HashMap<String, Value>, String>,
    > {
        let served = self.served(&mids.iter().map(String::as_str).collect::<Vec<_>>());
        let wait = self
            .blocking
            .load(std::sync::atomic::Ordering::SeqCst)
            .then(|| (self.entered.clone(), self.released.clone()));
        Box::pin(async move {
            if let Some((entered, released)) = wait {
                entered.notify_one();
                // Answers once the semaphore is closed.
                let _ = released.acquire().await;
            }
            Ok(served)
        })
    }

    fn profile(&self) -> &'static str {
        crate::compaction::PI_SERIALIZER_PROFILE
    }
}

/// [`running_with_a_result`] on a head whose messages are read back from the returned
/// journal, which answers at once until [`slow_down`]: the runner keeps only an index row
/// for each message, as for any host whose store it knows.
async fn running_on_a_journal(rig: &Rig) -> Arc<SlowJournal> {
    let journal = Arc::new(SlowJournal::new());
    rig.runner
        .store
        .write(&rig.reference, |tx| {
            tx.put_content_locator(&store::harness_content::ContentLocator::Pi {
                file: "pi-rows.jsonl".into(),
                session: "pi-rows".into(),
            })
        })
        .unwrap();
    rig.runner
        .store
        .install_test_reader(&rig.reference, journal.clone());
    let mut asked = row("a1", "assistant", 2, Some("toolUse"));
    asked["message"]["content"] = json!([{"type": "toolCall", "id": "call_1", "name": "read",
        "arguments": {}}]);
    let result = json!({"type": "message", "id": "r1", "parentId": "a1",
        "timestamp": "2026-10-31T10:00:03.000Z",
        "message": {"role": "toolResult", "toolCallId": "call_1", "toolName": "read",
            "content": [{"type": "text", "text": "read"}], "isError": false}});
    let rows = [row("u1", "user", 1, None), asked, result];
    journal.rows.lock().unwrap().extend(
        rows.iter()
            .map(|row| (row["id"].as_str().unwrap().to_owned(), row.clone())),
    );
    rig.send(&rows, false).await;
    assert!(
        rig.entry("a1").raw.is_empty(),
        "the runner kept the reply's body, so no read of it reaches the journal"
    );
    journal
}

/// Forget the bodies read so far, so the next read of a reply goes to `journal`, and make
/// `journal` hold each read until it is released.
fn slow_down(rig: &Rig, journal: &Arc<SlowJournal>) {
    rig.runner.forget_cached_bodies(&rig.reference);
    rig.runner
        .store
        .install_test_reader(&rig.reference, journal.clone());
    journal.block();
}

/// Run `work` in the background while `journal` holds the first harness read it makes,
/// and run `meanwhile` (another request's write, say) while that read waits. Answers
/// whether the session's lock could be taken then, and what `work` answered once the
/// read was released.
async fn while_the_harness_reads<T: Send + 'static>(
    rig: &Rig,
    journal: &SlowJournal,
    work: impl std::future::Future<Output = T> + Send + 'static,
    meanwhile: impl FnOnce(&Rig),
) -> (bool, T) {
    let working = tokio::spawn(work);
    tokio::time::timeout(
        std::time::Duration::from_secs(10),
        journal.entered.notified(),
    )
    .await
    .expect("the work never read a message from the harness");
    let free = rig.runner.try_lock(&rig.reference).is_some();
    meanwhile(rig);
    journal.release();
    let answer = tokio::time::timeout(std::time::Duration::from_secs(10), working)
        .await
        .expect("the work didn't finish once the harness answered")
        .unwrap();
    (free, answer)
}

/// Observe the session in the background while `journal` holds the first harness read
/// the pass makes, and say whether the session's lock could be taken while it waited.
async fn lock_free_while_the_harness_reads(rig: &Rig, journal: &SlowJournal) -> bool {
    let runner = rig.runner.clone();
    let reference = rig.reference.clone();
    let observing = async move { runner.observe(&reference).await };
    while_the_harness_reads(rig, journal, observing, |_| {})
        .await
        .0
}

/// A write another request makes to the session while a read waits: an event appended to
/// its log, which changes the version a released lock is checked against.
fn written_elsewhere(rig: &Rig) {
    rig.runner
        .store
        .write(&rig.reference, |tx| {
            tx.event(json!({"event": "written_elsewhere"}));
            Ok(())
        })
        .unwrap();
}

/// An observation pass reads the active run's newest reply back from the harness with the
/// session's lock released: a harness that is slow to answer, such as the OpenCode 2
/// server every session shares, doesn't hold up every request that needs the lock.
#[tokio::test]
async fn a_pass_reads_the_runs_reply_from_the_harness_without_the_sessions_lock() {
    let rig = Rig::new().await;
    let journal = running_on_a_journal(&rig).await;
    slow_down(&rig, &journal);
    assert!(
        lock_free_while_the_harness_reads(&rig, &journal).await,
        "the session's lock was held while the harness was read"
    );
}

/// The same for the read of the newest reply that decides whether a send waiting for a
/// tool result is due, which the pass makes before it reads the run's reply.
#[tokio::test]
async fn a_pass_reads_whether_a_tool_result_is_due_without_the_sessions_lock() {
    let rig = Rig::new().await;
    let journal = running_on_a_journal(&rig).await;
    waiting_for_a_result(&rig, "later").await;
    slow_down(&rig, &journal);
    assert!(
        lock_free_while_the_harness_reads(&rig, &journal).await,
        "the session's lock was held while the harness was read"
    );
}

/// A message of a batch, as the extension's bridge hands `row` over.
fn message(row: &Value) -> Message {
    Message {
        mid: row["id"].as_str().unwrap().into(),
        live: false,
        point_read: false,
        tag_rendered: Some(false),
        digest: store::transcript::digest(row),
        edit: None,
        tags: vec![],
        message: row.clone(),
    }
}

/// Landing the sends waiting for the request's tool results, as the module does when Pi
/// asks before each model request (`Runner::land_request_rides`).
fn landing(
    rig: &Rig,
) -> impl std::future::Future<Output = Result<(), crate::Error>> + Send + 'static {
    let runner = rig.runner.clone();
    let reference = rig.reference.clone();
    async move { runner.land_request_rides(&reference, None).await }
}

/// The run's tool calls, as `run.tool_calls` serves them for `run`.
fn listing(
    rig: &Rig,
    run: &str,
) -> impl std::future::Future<Output = Result<Value, Refusal>> + Send + 'static {
    let runner = rig.runner.clone();
    let binding = rig.binding.clone();
    let body = serde_json::to_vec(&json!({"method": "run.tool_calls", "params": {"run_id": run}}))
        .unwrap();
    async move {
        let reply = runner.dispatch(&binding, &body).await?;
        Ok(serde_json::from_str::<Value>(&reply).unwrap())
    }
}

/// The host rewriting its history after the first entry: `u1` survives and a new reply
/// `a2`, which `journal` holds too, follows it, taken in by the same write.
fn rewrite_after_the_first(
    rig: &Rig,
    journal: &SlowJournal,
) -> impl std::future::Future<Output = Result<crate::bridge::shim_v4::BatchAck, &'static str>>
       + Send
       + 'static {
    let rewritten = row("a2", "assistant", 4, Some("stop"));
    journal
        .rows
        .lock()
        .unwrap()
        .insert("a2".into(), rewritten.clone());
    let runner = rig.runner.clone();
    let reference = rig.reference.clone();
    let lineage = runner.session(&reference).unwrap().unwrap().lineage;
    async move {
        let batch = Batch {
            lineage,
            base: None,
            steps: vec![],
            refusal: None,
            resync: None,
            messages: vec![message(&rewritten)],
        };
        let read_at = runner.dispatch_mark();
        runner
            .replace_after_prefix(&reference, 1, batch, Default::default(), read_at)
            .await
    }
}

/// How many times the session's log says `send` was delivered.
fn deliveries(rig: &Rig, send: &str) -> usize {
    rig.runner
        .event_log(&rig.reference)
        .iter()
        .filter(|event| event["event"] == "delivered" && event["send_id"] == send)
        .count()
}

/// A model request's landing reads the reply whose tool results it carries back from the
/// harness with the session's lock released.
#[tokio::test]
async fn a_landing_reads_the_carrying_reply_from_the_harness_without_the_sessions_lock() {
    let rig = Rig::new().await;
    let journal = running_on_a_journal(&rig).await;
    let rode = waiting_for_a_result(&rig, "rode").await;
    slow_down(&rig, &journal);
    let (free, landed) = while_the_harness_reads(&rig, &journal, landing(&rig), |_| {}).await;
    assert!(
        free,
        "the session's lock was held while the harness was read"
    );
    landed.unwrap();
    assert_eq!(deliveries(&rig, &rode), 1);
}

/// A landing whose session changed while the harness answered landed nothing, so it runs
/// again under the lock, and the send is delivered exactly once.
#[tokio::test]
async fn a_landing_that_finds_the_session_changed_runs_again_and_lands_once() {
    let rig = Rig::new().await;
    let journal = running_on_a_journal(&rig).await;
    let rode = waiting_for_a_result(&rig, "rode").await;
    slow_down(&rig, &journal);
    let (_, landed) =
        while_the_harness_reads(&rig, &journal, landing(&rig), written_elsewhere).await;
    landed.unwrap();
    assert_eq!(deliveries(&rig, &rode), 1);
    let delivered = send_record(&rig, &rode)
        .delivered
        .expect("the landing is recorded");
    assert!(delivered.is_delivered(), "{delivered:?}");
}

/// `run.tool_calls` reads the run's messages back from the harness with the session's lock
/// released. The observation it starts with finds the run's reply among the bodies read
/// lately, so the first read the harness answers is the run's.
#[tokio::test]
async fn run_tool_calls_reads_the_runs_messages_without_the_sessions_lock() {
    let rig = Rig::new().await;
    let journal = running_on_a_journal(&rig).await;
    let run = rig.entry("u1").run_id.expect("u1 started a run");
    journal.block();
    let (free, page) = while_the_harness_reads(&rig, &journal, listing(&rig, &run), |_| {}).await;
    assert!(
        free,
        "the session's lock was held while the harness was read"
    );
    let page = page.unwrap();
    assert!(page.to_string().contains("call_1"), "{page}");
}

/// A `run.tool_calls` read whose session changed while the harness answered wrote
/// nothing, so it reads again under the lock and answers the page.
#[tokio::test]
async fn run_tool_calls_that_find_the_session_changed_read_again() {
    let rig = Rig::new().await;
    let journal = running_on_a_journal(&rig).await;
    let run = rig.entry("u1").run_id.expect("u1 started a run");
    journal.block();
    let (_, page) =
        while_the_harness_reads(&rig, &journal, listing(&rig, &run), written_elsewhere).await;
    let page = page.unwrap();
    assert!(page.to_string().contains("call_1"), "{page}");
}

/// A rewrite of the history after its first entries reads those survivors back from the
/// harness with the session's lock released.
#[tokio::test]
async fn a_rewrite_reads_its_survivors_from_the_harness_without_the_sessions_lock() {
    let rig = Rig::new().await;
    let journal = running_on_a_journal(&rig).await;
    journal.block();
    let rewrite = rewrite_after_the_first(&rig, &journal);
    let (free, ack) = while_the_harness_reads(&rig, &journal, rewrite, |_| {}).await;
    assert!(
        free,
        "the session's lock was held while the harness was read"
    );
    let ack = ack.unwrap_or_else(|refusal| panic!("the rewrite was refused: {refusal}"));
    let stored: Vec<_> = ack.assigned.iter().map(|a| a.mid.as_str()).collect();
    assert_eq!(stored, ["a2"]);
}

/// A rewrite moves the session in one write with what it read, so one whose session
/// changed while the harness answered is refused as busy, with nothing written, and the
/// host hands the messages over again.
#[tokio::test]
async fn a_rewrite_that_finds_the_session_changed_is_refused_busy() {
    let rig = Rig::new().await;
    let journal = running_on_a_journal(&rig).await;
    let lineage = rig.runner.session(&rig.reference).unwrap().unwrap().lineage;
    journal.block();
    let rewrite = rewrite_after_the_first(&rig, &journal);
    let (_, ack) = while_the_harness_reads(&rig, &journal, rewrite, written_elsewhere).await;
    assert_eq!(ack.map(|_| ()), Err(crate::bridge::shim_v4::SESSION_BUSY));
    let session = rig.runner.session(&rig.reference).unwrap().unwrap();
    assert_eq!(
        session.lineage, lineage,
        "the session moved to another line"
    );
    let stored = rig
        .runner
        .store
        .snapshot(&rig.reference, |tx| tx.message_assignment("a2"))
        .unwrap();
    assert!(stored.is_none(), "the rewrite stored the new reply");
}
