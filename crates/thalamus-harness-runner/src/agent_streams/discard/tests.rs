use super::*;
use crate::agent_streams::{
    producer, producer::Head, sources::Source, stand_in::StandInDoor, Pacing,
};
use crate::runner::stand_in::{self, Fixture};
use serde_json::json;
use std::{collections::VecDeque, sync::atomic::Ordering::SeqCst};

mod fragments;
mod legacy;

const AGENT: &str = "agent_retired_head";
const FIRST_CHAT: &[u8] = b"{\"first\":\"chat\"}\n";

#[derive(Default)]
struct Resolve {
    responses: Mutex<VecDeque<Result<Resolution, DoorError>>>,
    calls: Mutex<Vec<String>>,
}

#[async_trait::async_trait]
impl Resolver for Resolve {
    async fn resolve(&self, agent: &str) -> Result<Resolution, DoorError> {
        self.calls.lock().unwrap().push(agent.to_owned());
        self.responses
            .lock()
            .unwrap()
            .pop_front()
            .expect("unexpected agent.resolve")
    }
}

struct Hosts;

#[async_trait::async_trait]
impl producer::Hosts for Hosts {
    async fn session_info(&self, _server: &str, _: &str) -> Result<Option<Vec<u8>>, String> {
        unreachable!("these heads stream files")
    }

    async fn version(&self, _: &Head) -> Option<String> {
        Some("test-1".into())
    }
}

struct Heads(Vec<Head>);

#[async_trait::async_trait]
impl producer::Heads for Heads {
    async fn heads(&self) -> Result<Vec<Head>, crate::Error> {
        Ok(self.0.clone())
    }
}

struct RecordingDoor {
    door: StandInDoor,
    checks_and_discards: Mutex<Vec<(&'static str, String)>>,
    offsets_started: Notify,
    cover_started: Notify,
    cover_finished: Notify,
    finish_cover: Option<Notify>,
    fragments: tokio::sync::watch::Sender<super::super::door::FragmentCapability>,
    fragment_actions: Mutex<Vec<(String, Value)>>,
    normal_calls: Mutex<Option<Vec<(String, Value)>>>,
    fragment_activity: Notify,
    finish_bind: Mutex<Option<Arc<Notify>>>,
    bind_replies: Mutex<VecDeque<Result<Value, DoorError>>>,
    delete_replies: Mutex<VecDeque<Result<Value, DoorError>>>,
    finish_delete: Mutex<Option<Arc<Notify>>>,
}

#[async_trait::async_trait]
impl Transport for RecordingDoor {
    fn fragment_capability(&self) -> super::super::door::FragmentCapability {
        self.fragments.borrow().clone()
    }

    async fn fragment_capability_changed(&self, seen: &super::super::door::FragmentCapability) {
        let _ = self
            .fragments
            .subscribe()
            .wait_for(|current| current != seen)
            .await;
    }

    async fn call(&self, method: &str, params: Value) -> Result<Value, DoorError> {
        use super::super::door::{FRAGMENT_BIND, FRAGMENT_DELETE};
        if method != FRAGMENT_BIND {
            if let Some(calls) = &mut *self.normal_calls.lock().unwrap() {
                calls.push((method.into(), params.clone()));
            }
        }
        if matches!(
            method,
            FRAGMENT_BIND | FRAGMENT_DELETE | "session.admit" | "session.discard"
        ) {
            self.fragment_actions
                .lock()
                .unwrap()
                .push((method.into(), params.clone()));
            self.fragment_activity.notify_one();
        }
        if let Some(replies) = match method {
            FRAGMENT_BIND => Some(&self.bind_replies),
            FRAGMENT_DELETE => Some(&self.delete_replies),
            _ => None,
        } {
            let finish = if method == FRAGMENT_DELETE {
                &self.finish_delete
            } else {
                &self.finish_bind
            };
            let finish = finish.lock().unwrap().take();
            if let Some(finish) = finish {
                finish.notified().await;
            }
            return replies
                .lock()
                .unwrap()
                .pop_front()
                .unwrap_or_else(|| Ok(json!({"accepted":true})));
        }
        if matches!(method, "session.offsets" | "session.discard") {
            let container = params["sessionRef"].as_str().unwrap();
            assert_eq!(params, json!({"sessionRef": container}));
            let action = if method == "session.offsets" {
                self.offsets_started.notify_one();
                "offsets"
            } else {
                "discard"
            };
            self.checks_and_discards
                .lock()
                .unwrap()
                .push((action, container.to_owned()));
        }
        if method == "session.cover" {
            self.cover_started.notify_one();
            if let Some(finish) = &self.finish_cover {
                finish.notified().await;
            }
        }
        let result = self.door.call(method, params).await;
        if method == "session.cover" {
            self.cover_finished.notify_one();
        }
        result
    }
}

struct Rig {
    pub runner: Fixture,
    binding: crate::runner::Binding,
    session: String,
    door: Arc<RecordingDoor>,
    resolver: Arc<Resolve>,
}

#[tokio::test]
async fn fleet_removed_wakes_closed_copy_retirement_only_after_two_deleted_answers() {
    let mut rig = Rig::new(
        true,
        [Ok(Resolution::Deleted), Ok(Resolution::Deleted)],
        false,
    )
    .await;
    let cut = "ab".repeat(16);
    let record = rig.runner.runner.session(&rig.session).unwrap().unwrap();
    let native = &record.host.unwrap().native_id.0;
    let refs = json!([{"ref_kind":"opencode2-session","ref":rig.session}]);
    let release = json!({"cutId":cut,"refs":refs,"archive":"cd".repeat(16)});
    let digest = json!([[rig.session,{"end":2,"digest":"11".repeat(32),"floor":0,"midstate":{"chaining":"00".repeat(32),"tail":""}}]]);
    rig.runner.store.with_conn_fenced(|tx| {
        tx.execute("INSERT INTO runner_move_cut VALUES (?1,?2,'released')", params![cut, refs.to_string()])?;
        tx.execute("INSERT INTO runner_move_reply VALUES (?1,'agent_data.release',?2,'{\"enforced\":true}')", params![cut, release.to_string()])?;
        tx.execute("INSERT INTO runner_move_reply VALUES (?1,'internal.export_digests','null',?2)", params![cut, digest.to_string()])?;
        tx.execute("INSERT INTO runner_move_freeze VALUES (?1,?2,?3,?4)", params![rig.session, cut, record.session, native])?;
        enqueue_closed(tx, &rig.session, AGENT, rig.runner.runner.now())
    }).unwrap();
    rig.runner.restart();
    let producer = rig.producer(ContainerNaming::SessionRef, None);
    let worker = rig.worker(&producer);
    assert!(!worker.apply_notice(json!({"kind":"changes","token":"process:4","agents":[],"removed":[{"agentId":AGENT,"version":4}]})).await.unwrap());
    assert_eq!(worker.one().await.unwrap(), Some(0));
    assert_eq!(worker.one().await.unwrap(), Some(CONFIRM_MS));
    assert_eq!(rig.resolver.calls.lock().unwrap().len(), 1);
    assert!(rig
        .runner
        .runner
        .session(&rig.session)
        .unwrap()
        .unwrap()
        .expired_at
        .is_none());
    rig.advance(CONFIRM_MS);
    assert_eq!(worker.one().await.unwrap(), Some(0));
    assert_eq!(rig.resolver.calls.lock().unwrap().len(), 2);
    rig.runner.host.retirement_reader_ready.store(false, SeqCst);
    worker.one().await.unwrap();
    assert!(rig
        .runner
        .runner
        .session(&rig.session)
        .unwrap()
        .unwrap()
        .expired_at
        .is_none());
    rig.runner.host.retirement_reader_ready.store(true, SeqCst);
    rig.advance(CONFIRM_MS);
    worker.one().await.unwrap();
    assert!(rig
        .runner
        .runner
        .session(&rig.session)
        .unwrap()
        .unwrap()
        .expired_at
        .is_some());
    assert_eq!(rig.discards(), [rig.session.clone()]);
    let token: String = rig
        .runner
        .store
        .with_read(|conn| {
            conn.query_row(
                "SELECT reply FROM runner_move_reply WHERE op='internal.fleet_identity_watch'",
                [],
                |row| row.get(0),
            )
        })
        .unwrap();
    assert_eq!(token, "process:4");
}

/// Start the binding's session, whose starter's policy says `backup`.
async fn start(
    runner: &stand_in::Fixture,
    binding: &crate::runner::Binding,
    send: &str,
    backup: bool,
) {
    let plan: Value = serde_json::from_str(include_str!(
        "../../../../thalamus-harness-module/tests/fixtures/fetch-plan-v1/broca-worker.json"
    ))
    .unwrap();
    let start = json!({
        "prompt":"hello", "send_id":send, "plan":plan,
        "retention_policy": {"keep":"forever", "archive_after_days":0, "backup":backup, "request_dumps":false},
    });
    runner.call(binding, "session.send", start).await.unwrap();
}

impl Rig {
    async fn new(
        head: bool,
        replies: impl IntoIterator<Item = Result<Resolution, DoorError>>,
        stall_cover: bool,
    ) -> Self {
        Self::asking(head, false, replies, stall_cover).await
    }

    /// A session whose starter's policy says `backup`.
    async fn asking(
        head: bool,
        backup: bool,
        replies: impl IntoIterator<Item = Result<Resolution, DoorError>>,
        stall_cover: bool,
    ) -> Self {
        let runner = stand_in::fixture();
        let mut binding = stand_in::owner();
        if head {
            let stamp = binding.stamp.as_mut().unwrap();
            stamp.kind = subc_protocol::scope::ScopeKind::Head;
            stamp.owner_authorized = true;
            stamp.attributes.agent_id = Some(AGENT.into());
        }
        start(&runner, &binding, "first", backup).await;
        let session = binding.session_ref().unwrap();
        runner.handover_finished(&session).await;
        if backup {
            // A session is erased only once its run has ended.
            runner.host.answer(&runner.host.only(), "hello");
            runner.observe(&session).await;
        }
        let record = runner.runner.session(&session).unwrap().unwrap();
        assert_eq!(record.launch.agent.as_deref(), head.then_some(AGENT));
        Self {
            runner,
            binding,
            session,
            door: Arc::new(RecordingDoor {
                door: StandInDoor::uploading(),
                checks_and_discards: Mutex::default(),
                offsets_started: Notify::new(),
                cover_started: Notify::new(),
                cover_finished: Notify::new(),
                finish_cover: stall_cover.then(Notify::new),
                fragments: tokio::sync::watch::channel(
                    super::super::door::FragmentCapability::Absent,
                )
                .0,
                fragment_actions: Mutex::default(),
                normal_calls: Mutex::default(),
                fragment_activity: Notify::new(),
                finish_bind: Mutex::default(),
                bind_replies: Mutex::default(),
                delete_replies: Mutex::default(),
                finish_delete: Mutex::default(),
            }),
            resolver: Arc::new(Resolve {
                responses: Mutex::new(replies.into_iter().collect()),
                ..Resolve::default()
            }),
        }
    }

    fn head(&self) -> Head {
        let path = self.runner._dir.path().join("chat.jsonl");
        std::fs::write(&path, FIRST_CHAT).unwrap();
        Head {
            session_ref: self.session.clone(),
            harness: crate::runner::host::PI.into(),
            native: "native-s1".into(),
            source: Source::File { path },
            project_root: self.runner._dir.path().display().to_string(),
            last_activity: 1,
        }
    }

    fn producer(&self, naming: ContainerNaming, head: Option<Head>) -> producer::Producer {
        producer::spawn(producer::Parts {
            store: self.runner.store.clone(),
            door: self.door.clone(),
            heads: Arc::new(Heads(head.into_iter().collect())),
            hosts: Arc::new(Hosts),
            pacing: Pacing::default(),
            restored: false,
            naming,
            stops: Arc::new(|_| {}),
        })
        .unwrap()
    }

    fn worker(&self, producer: &producer::Producer) -> Worker {
        let clock = self.runner.clock.clone();
        Worker {
            runner: Some(Arc::downgrade(&self.runner.runner)),
            store: self.runner.store.clone(),
            door: Door::new(self.door.clone()),
            resolver: self.resolver.clone(),
            cover: producer.cover.clone(),
            clock: Arc::new(move || clock.load(SeqCst)),
            warning: Arc::default(),
            fragment_refusals: Default::default(),
        }
    }

    fn advance(&self, millis: u64) {
        self.runner.clock.fetch_add(millis, SeqCst);
    }

    async fn release(&self) {
        self.runner
            .call(&self.binding, "session.release", json!({}))
            .await
            .unwrap();
    }

    fn container(&self) -> String {
        crate::agent_data::STREAM_NAMING.container(&self.session)
    }

    fn calls(&self) -> Vec<String> {
        self.resolver.calls.lock().unwrap().clone()
    }

    fn discards(&self) -> Vec<String> {
        self.door
            .checks_and_discards
            .lock()
            .unwrap()
            .iter()
            .filter_map(|(action, container)| (*action == "discard").then_some(container.clone()))
            .collect()
    }

    async fn cover_started(&self) {
        tokio::time::timeout(Duration::from_secs(5), self.door.cover_started.notified())
            .await
            .unwrap();
    }
}

/// Wait until the session's stream ends with `bytes`.
async fn streamed(rig: &Rig, producer: &producer::Producer, bytes: &[u8]) {
    let door = &rig.door.door;
    let done = tokio::time::timeout(Duration::from_secs(60), async {
        while !door.stream(&rig.container()).1.ends_with(bytes) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    });
    if done.await.is_err() {
        let (floor, held) = door.stream(&rig.container());
        panic!(
            "the session isn't streamed: {} bytes from {floor}, {} calls, {} admits, stopped: {:?}",
            held.len(),
            door.all_calls(),
            door.calls("session.admit"),
            producer.stopped.lock().unwrap()
        );
    }
}

/// A session without an agent is streamed because its starter asked. Once it is erased
/// here its container is discarded, without asking about an agent.
#[tokio::test(start_paused = true)]
async fn a_backup_that_was_asked_for_ends_with_its_session() {
    let mut rig = Rig::asking(false, true, [], false).await;
    let naming = crate::agent_data::STREAM_NAMING;
    let producer = rig.producer(naming, Some(rig.head()));
    streamed(&rig, &producer, FIRST_CHAT).await;
    let worker = rig.worker(&producer);
    rig.runner.host.retirement_reader_ready.store(false, SeqCst);
    rig.release().await;
    assert_eq!(worker.one().await.unwrap(), None, "it isn't erased yet");
    rig.runner.host.retirement_reader_ready.store(true, SeqCst);
    rig.runner.runner.sweep().await;
    assert!(rig
        .runner
        .runner
        .session(&rig.session)
        .unwrap()
        .unwrap()
        .expired_at
        .is_some());

    // The discard is owed durably: refusals that may pass and a restart only delay it.
    for code in ["lease_acquiring", "trim_cut_reserved"] {
        rig.door
            .door
            .refuse_next("session.discard", code, Value::Null);
    }
    assert_eq!(worker.one().await.unwrap(), Some(0));
    assert_eq!(worker.one().await.unwrap(), Some(5_000));
    drop((worker, producer));
    rig.runner.restart();
    let producer = rig.producer(naming, Some(rig.head()));
    let worker = rig.worker(&producer);
    rig.advance(5_000);
    assert_eq!(worker.one().await.unwrap(), Some(0));
    rig.advance(10_000);
    assert_eq!(worker.one().await.unwrap(), Some(0));
    assert_eq!(rig.discards(), vec![rig.container(); 3]);
    let (floor, bytes) = rig.door.door.stream(&rig.container());
    assert!(floor > 0 && bytes.is_empty());
    assert_eq!(
        worker.one().await.unwrap(),
        None,
        "nothing is owed any more"
    );
    assert!(rig.calls().is_empty(), "there is no agent to ask about");

    // The name can be used again. The new session is streamed whole, behind the empty part.
    start(&rig.runner, &rig.binding, "again", true).await;
    streamed(&rig, &producer, FIRST_CHAT).await;
    assert_eq!(rig.discards().len(), 3);
    drop((worker, producer));
    rig.runner.restart();
    let producer = rig.producer(naming, None);
    assert_eq!(rig.worker(&producer).one().await.unwrap(), None);
}

/// The person switched the harness off and then deletes a chat of it. The records and the backup
/// go at once. The harness's own copy goes when it is switched on again.
#[tokio::test(start_paused = true)]
async fn a_chat_is_deleted_although_its_harness_is_switched_off() {
    let mut rig = Rig::asking(false, true, [], false).await;
    let naming = crate::agent_data::STREAM_NAMING;
    let producer = rig.producer(naming, Some(rig.head()));
    streamed(&rig, &producer, FIRST_CHAT).await;
    drop(producer);
    let hosts = rig.runner.runner.hosts.clone();
    rig.runner.restart_with(Default::default());
    let producer = rig.producer(naming, None);
    let worker = rig.worker(&producer);

    let released = rig.runner.call(&rig.binding, "session.release", json!({}));
    assert_eq!(released.await.unwrap(), json!({"state":"deleted"}));
    let record = rig.runner.runner.session(&rig.session).unwrap().unwrap();
    let runner = &rig.runner.runner;
    assert!(runner
        .erased_as_far_as_possible(&rig.session, &record)
        .unwrap());
    assert!(!runner
        .cleanup_complete(&rig.session, &record.lineage)
        .unwrap());
    assert_eq!(worker.one().await.unwrap(), Some(0));
    assert_eq!(rig.discards(), [rig.container()]);
    assert!(!rig.runner.host.session(|session| session.deleted));

    rig.runner.restart_with(hosts);
    rig.runner.runner.sweep().await;
    assert!(rig.runner.host.session(|session| session.deleted));
    assert!(rig
        .runner
        .runner
        .cleanup_complete(&rig.session, &record.lineage)
        .unwrap());
}

/// A refusal that passes only after hours doesn't end the attempts: nobody else would
/// remove what the person deleted.
#[tokio::test(start_paused = true)]
async fn an_owed_discard_outlives_a_long_outage() {
    let rig = Rig::asking(false, true, [], false).await;
    let producer = rig.producer(crate::agent_data::STREAM_NAMING, None);
    let worker = rig.worker(&producer);
    rig.release().await;
    for _ in 0..30 {
        rig.door
            .door
            .refuse_next("session.discard", "unavailable", Value::Null);
        assert_eq!(worker.one().await.unwrap(), Some(0));
        rig.advance(MAX_BACKOFF_MS);
    }
    assert_eq!(worker.one().await.unwrap(), Some(0));
    assert_eq!(rig.discards().len(), 31);
    assert_eq!(worker.one().await.unwrap(), None);
}

/// A deleted chat may go on on another computer, which this one's store needn't know: its
/// stream is discarded only once Engram says that it is here.
#[tokio::test(start_paused = true)]
async fn a_deleted_chats_stream_is_discarded_only_when_engram_says_that_it_is_here() {
    for (status, ours) in [
        (
            json!({"place":"another_computer", "inUse":false, "computerName":"Example"}),
            false,
        ),
        (json!({"place":"moved_away", "inUse":false}), false),
        // The computer that the backup is from still uses it.
        (json!({"place":"free", "inUse":true}), false),
        (json!({"place":"free", "inUse":false}), true),
        (json!({"place":"this_computer", "inUse":false}), true),
    ] {
        let mut rig = Rig::asking(false, true, [], false).await;
        let naming = crate::agent_data::STREAM_NAMING;
        let producer = rig.producer(naming, None);
        let worker = rig.worker(&producer);
        rig.release().await;
        // The question gets no answer, or one that says nothing.
        rig.door
            .door
            .refuse_next("session.status", "unavailable", Value::Null);
        rig.door.door.set_status(
            &rig.container(),
            json!({"place":"unavailable", "inUse":false}),
        );
        for pause in [5_000, 10_000] {
            assert_eq!(worker.one().await.unwrap(), Some(0), "{status}");
            assert_eq!(worker.one().await.unwrap(), Some(pause), "{status}");
            rig.advance(pause);
        }
        assert!(fenced(&rig.runner.store).unwrap().is_empty(), "{status}");
        assert_eq!(
            owed(&rig.runner.store).unwrap(),
            [rig.session.clone()].into(),
            "{status}"
        );
        drop((worker, producer));
        rig.runner.restart();
        assert!(rig.discards().is_empty(), "{status}");

        rig.door.door.set_status(&rig.container(), status.clone());
        let producer = rig.producer(naming, None);
        let worker = rig.worker(&producer);
        assert_eq!(worker.one().await.unwrap(), Some(0), "{status}");
        assert_eq!(worker.one().await.unwrap(), None, "{status}");
        assert_eq!(rig.discards().len(), usize::from(ours), "{status}");
        assert!(owed(&rig.runner.store).unwrap().is_empty(), "{status}");
    }
}

/// Engram discards a stream without looking at who has it now. So a try that failed isn't
/// repeated once another computer has the chat.
#[tokio::test(start_paused = true)]
async fn a_failed_discard_is_not_repeated_after_the_chat_went_elsewhere() {
    let rig = Rig::asking(false, true, [], false).await;
    let producer = rig.producer(crate::agent_data::STREAM_NAMING, None);
    let worker = rig.worker(&producer);
    rig.release().await;
    let door = &rig.door.door;
    door.refuse_next("session.discard", "unavailable", Value::Null);
    assert_eq!(worker.one().await.unwrap(), Some(0));
    assert_eq!(rig.discards().len(), 1);
    // Also after a stop here the next try asks first.
    assert!(fenced(&rig.runner.store).unwrap().is_empty());

    let elsewhere = json!({"place":"another_computer", "inUse":true, "computerName":"Example"});
    door.set_status(&rig.container(), elsewhere);
    rig.advance(MAX_BACKOFF_MS);
    assert_eq!(worker.one().await.unwrap(), Some(0));
    assert_eq!(worker.one().await.unwrap(), None);
    assert_eq!(rig.discards().len(), 1);
    assert!(owed(&rig.runner.store).unwrap().is_empty());
}

/// The version before asked about an agent that such a stream doesn't have, and gave up at the
/// refusal. After the update the stream is discarded all the same.
#[tokio::test(start_paused = true)]
async fn a_discard_that_the_version_before_gave_up_is_taken_up_again() {
    let rig = Rig::asking(false, true, [], false).await;
    rig.release().await;
    rig.runner
        .store
        .with_conn_fenced(|tx| {
            tx.execute(
                "UPDATE harness_runner_stream_discard
                 SET due_at_ms=NULL, failures=1, warning='agent.resolve refused'",
                [],
            )
        })
        .unwrap();
    assert!(owed(&rig.runner.store).unwrap().is_empty());
    let producer = rig.producer(crate::agent_data::STREAM_NAMING, None);
    let owed = owed(&rig.runner.store).unwrap();
    assert_eq!(owed, [rig.session.clone()].into());
    let worker = rig.worker(&producer);
    assert_eq!(worker.one().await.unwrap(), Some(0));
    assert_eq!(rig.discards().len(), 1);
    assert_eq!(worker.one().await.unwrap(), None);
}

/// An Engram that can't say who has the chat: nothing is discarded, also when the stream is here.
#[tokio::test(start_paused = true)]
async fn an_engram_that_cannot_say_who_has_the_chat_keeps_its_stream() {
    let rig = Rig::asking(false, true, [], false).await;
    rig.door.door.forget_status_operation();
    let door = Door::new(rig.door.clone() as Arc<dyn Transport>);
    door.admit(&rig.container(), 0, b"chat").await.unwrap();
    let producer = rig.producer(crate::agent_data::STREAM_NAMING, None);
    let worker = rig.worker(&producer);
    rig.release().await;
    assert_eq!(worker.one().await.unwrap(), Some(0));
    assert_eq!(worker.one().await.unwrap(), Some(5_000));
    assert!(rig.discards().is_empty());
}

async fn confirm(rig: &Rig, worker: &Worker) {
    rig.release().await;
    assert_eq!(
        worker.one().await.unwrap(),
        Some(0),
        "release must enqueue agent.resolve"
    );
    assert_eq!(worker.one().await.unwrap(), Some(60_000));
    rig.advance(60_000);
    assert_eq!(worker.one().await.unwrap(), Some(0));
    assert_eq!(rig.calls(), [AGENT, AGENT]);
    assert!(rig.discards().is_empty());
}

#[tokio::test(start_paused = true)]
async fn released_head_is_discarded_once_after_two_deleted_answers_a_minute_apart() {
    let rig = Rig::new(
        true,
        [Ok(Resolution::Deleted), Ok(Resolution::Deleted)],
        false,
    )
    .await;
    let active = crate::agent_data::STREAM_NAMING;
    let producer = rig.producer(active, Some(rig.head()));
    rig.cover_started().await;
    let (_, bytes) = rig.door.door.stream(&rig.container());
    assert!(bytes.ends_with(FIRST_CHAT));
    let worker = rig.worker(&producer);
    rig.release().await;
    assert_eq!(
        worker.one().await.unwrap(),
        Some(0),
        "release must enqueue agent.resolve"
    );
    rig.advance(59_999);
    assert_eq!(worker.one().await.unwrap(), Some(1));
    assert_eq!(rig.calls(), [AGENT]);
    assert!(rig.discards().is_empty());
    rig.advance(1);
    worker.one().await.unwrap();
    worker.one().await.unwrap();
    assert_eq!(rig.calls(), [AGENT, AGENT]);
    assert_eq!(rig.discards(), [rig.container()]);
    assert_eq!(
        rig.door.door.stream(&rig.container()),
        (bytes.len() as u64, Vec::new())
    );
    rig.release().await;
    assert_eq!(worker.one().await.unwrap(), None);
}

#[tokio::test(start_paused = true)]
async fn live_and_merged_heads_keep_their_streams_and_workers_are_not_resolved() {
    for (head, replies) in [
        (true, vec![Ok(Resolution::Merged)]),
        (true, vec![Ok(Resolution::Live)]),
        (false, vec![]),
    ] {
        let rig = Rig::new(head, replies, false).await;
        let producer = rig.producer(crate::agent_data::STREAM_NAMING, None);
        let worker = rig.worker(&producer);
        rig.release().await;
        assert_eq!(worker.one().await.unwrap(), head.then_some(0));
        rig.advance(60_000);
        assert_eq!(worker.one().await.unwrap(), None);
        assert_eq!(rig.calls().len(), usize::from(head));
        assert!(rig.discards().is_empty());
    }
}

#[tokio::test(start_paused = true)]
async fn one_deleted_answer_followed_by_an_error_does_not_discard() {
    let rig = Rig::new(
        true,
        [
            Ok(Resolution::Deleted),
            Err(DoorError::new("store_unavailable", "test outage")),
            Ok(Resolution::Deleted),
        ],
        false,
    )
    .await;
    let producer = rig.producer(crate::agent_data::STREAM_NAMING, None);
    let worker = rig.worker(&producer);
    rig.release().await;
    worker.one().await.unwrap();
    rig.advance(60_000);
    worker.one().await.unwrap();
    assert_eq!(worker.one().await.unwrap(), Some(5_000));
    assert!(rig.discards().is_empty());
    rig.advance(5_000);
    worker.one().await.unwrap();
    assert_eq!(worker.one().await.unwrap(), Some(60_000));
    assert!(rig.discards().is_empty());
}

#[tokio::test(start_paused = true)]
async fn discard_waits_for_in_flight_cover_and_stops_future_stream_writes() {
    let rig = Rig::new(
        true,
        [Ok(Resolution::Deleted), Ok(Resolution::Deleted)],
        true,
    )
    .await;
    let active = crate::agent_data::STREAM_NAMING;
    let head = rig.head();
    let producer = rig.producer(active, Some(head.clone()));
    rig.cover_started().await;
    let worker = rig.worker(&producer);
    confirm(&rig, &worker).await;
    worker.one().await.unwrap();
    assert!(
        rig.discards().is_empty(),
        "the producer still has a door call in flight"
    );
    assert_eq!(worker.one().await.unwrap(), Some(5_000));
    let refusal = producer.cover.session(head.clone()).await.unwrap_err();
    assert!(refusal.message.contains("retirement was confirmed"));

    rig.door.finish_cover.as_ref().unwrap().notify_one();
    rig.door.cover_finished.notified().await;
    assert!(producer.cover.quiesce(&rig.session).await.unwrap());
    rig.advance(5_000);
    worker.one().await.unwrap();
    assert_eq!(rig.discards(), [rig.container()]);

    // Rediscovering even a stale head record after restart cannot revive its stream.
    let admits = rig.door.door.calls("session.admit");
    drop((worker, producer));
    let Source::File { path } = &head.source else {
        unreachable!()
    };
    std::fs::write(path, b"{\"first\":\"chat\"}\n{\"second\":\"chat\"}\n").unwrap();
    let restarted = rig.producer(active, Some(head.clone()));
    let refusal = restarted.cover.session(head).await.unwrap_err();
    assert!(refusal.message.contains("retirement was confirmed"));
    tokio::time::advance(Duration::from_secs(31)).await;
    assert_eq!(rig.door.door.calls("session.admit"), admits);
}

#[tokio::test(start_paused = true)]
async fn confirmed_discard_waits_for_engram_restore_recovery() {
    let rig = Rig::new(
        true,
        [Ok(Resolution::Deleted), Ok(Resolution::Deleted)],
        false,
    )
    .await;
    let producer = rig.producer(crate::agent_data::STREAM_NAMING, None);
    let worker = rig.worker(&producer);
    confirm(&rig, &worker).await;
    rig.door
        .door
        .refuse_next("session.discard", "restore_recovery_pending", Value::Null);
    worker.one().await.unwrap();
    assert_eq!(rig.discards(), [rig.container()]);
    assert_eq!(worker.one().await.unwrap(), Some(300_000));
    rig.advance(300_000);
    worker.one().await.unwrap();
    assert_eq!(rig.discards(), [rig.container(), rig.container()]);
    assert_eq!(worker.one().await.unwrap(), None);
}

#[tokio::test(start_paused = true)]
async fn discard_retries_transient_refusals_but_stops_on_permanent_ones() {
    for (code, retry) in [
        ("unavailable", true),
        ("trim_cut_reserved", true),
        ("lease_acquiring", true),
        ("invalid_request", false),
        ("caller_forbidden", false),
        ("stream_label_too_long", false),
    ] {
        let rig = Rig::new(
            true,
            [Ok(Resolution::Deleted), Ok(Resolution::Deleted)],
            false,
        )
        .await;
        let producer = rig.producer(crate::agent_data::STREAM_NAMING, None);
        let worker = rig.worker(&producer);
        confirm(&rig, &worker).await;
        rig.door
            .door
            .refuse_next("session.discard", code, Value::Null);
        worker.one().await.unwrap();
        assert_eq!(rig.discards(), [rig.container()]);
        assert_eq!(worker.one().await.unwrap(), retry.then_some(5_000));
        rig.advance(5_000);
        worker.one().await.unwrap();
        assert_eq!(rig.discards().len(), if retry { 2 } else { 1 }, "{code}");
        assert_eq!(worker.one().await.unwrap(), None);
        worker.refresh_warning().unwrap();
        assert_eq!(
            worker
                .warning
                .lock()
                .unwrap()
                .as_ref()
                .is_some_and(|s| s.contains(code)),
            !retry
        );
    }
}

#[tokio::test(start_paused = true)]
async fn discarding_resumes_the_remaining_confirmation_wait_after_restart() {
    let rig = Rig::new(
        true,
        [Ok(Resolution::Deleted), Ok(Resolution::Deleted)],
        false,
    )
    .await;
    let mode = crate::agent_data::STREAM_NAMING;
    let producer = rig.producer(mode, None);
    let worker = rig.worker(&producer);
    rig.release().await;
    worker.one().await.unwrap();
    rig.advance(20_000);
    drop((worker, producer));
    let producer = rig.producer(mode, None);
    let restarted = rig.worker(&producer);
    assert_eq!(restarted.one().await.unwrap(), Some(40_000));
    rig.advance(39_999);
    assert_eq!(restarted.one().await.unwrap(), Some(1));
    assert_eq!(rig.calls(), [AGENT]);
    rig.advance(1);
    restarted.one().await.unwrap();
    restarted.one().await.unwrap();
    assert_eq!(rig.calls(), [AGENT, AGENT]);
    assert_eq!(rig.discards(), [rig.container()]);
}

#[tokio::test(start_paused = true)]
async fn discarding_session_ref_also_erases_the_recorded_legacy_container() {
    let rig = Rig::new(
        true,
        [Ok(Resolution::Deleted), Ok(Resolution::Deleted)],
        false,
    )
    .await;
    let head = rig.head();
    let legacy = rig.producer(ContainerNaming::Legacy, Some(head.clone()));
    rig.cover_started().await;
    drop(legacy);
    let active = rig.producer(ContainerNaming::SessionRef, Some(head));
    rig.cover_started().await;

    let legacy = ContainerNaming::Legacy.container(&rig.session);
    for container in [&legacy, &rig.session] {
        assert!(rig.door.door.stream(container).1.ends_with(FIRST_CHAT));
    }
    if crate::agent_data::STREAM_NAMING == ContainerNaming::SessionRef {
        rig.release().await;
    } else {
        // The default build releases the legacy container; enqueue the session-ref
        // path directly to exercise both names in that build too.
        rig.runner
            .store
            .with_conn_fenced(|tx| {
                enqueue(
                    tx,
                    &rig.session,
                    AGENT,
                    ContainerNaming::SessionRef,
                    rig.runner.runner.now(),
                )
            })
            .unwrap();
    }
    let worker = rig.worker(&active);
    worker.one().await.unwrap();
    rig.advance(60_000);
    for _ in 0..3 {
        worker.one().await.unwrap();
    }
    assert_eq!(rig.calls(), [AGENT, AGENT]);
    assert_eq!(rig.discards(), [rig.session.clone(), legacy.clone()]);
    assert_eq!(worker.one().await.unwrap(), None);
    for container in [&legacy, &rig.session] {
        assert!(rig.door.door.stream(container).1.is_empty());
    }
}

#[tokio::test(start_paused = true)]
async fn unknown_resolution_retries_to_a_durable_health_warning() {
    let rig = Rig::new(true, (0..12).map(|_| Ok(Resolution::Unknown)), false).await;
    let producer = rig.producer(crate::agent_data::STREAM_NAMING, None);
    let worker = rig.worker(&producer);
    rig.release().await;
    for delay in [
        5_000, 10_000, 20_000, 40_000, 80_000, 160_000, 300_000, 300_000, 300_000, 300_000, 300_000,
    ] {
        assert_eq!(worker.one().await.unwrap(), Some(0));
        assert_eq!(worker.one().await.unwrap(), Some(delay));
        rig.advance(delay);
    }
    assert_eq!(worker.one().await.unwrap(), Some(0));
    let restarted = rig.worker(&producer);
    assert_eq!(restarted.one().await.unwrap(), Some(LATE_RETRY_MS));
    assert_eq!(rig.calls().len(), 12);
    assert!(rig.discards().is_empty());
    restarted.refresh_warning().unwrap();
    assert!(restarted
        .warning
        .lock()
        .unwrap()
        .as_ref()
        .unwrap()
        .contains(TRIES_GO_ON));
}

/// What the build before gave up after half an hour, as it left the rows: one whose agent wasn't
/// confirmed as deleted yet, and one whose container it took for emptied. A row that was refused
/// for good stays.
#[tokio::test(start_paused = true)]
async fn a_stream_that_an_older_build_gave_up_is_taken_up_again() {
    let rows = |rig: &Rig| -> Vec<(Option<String>, Option<i64>, Option<String>)> {
        let read = |conn: &Connection| {
            conn.prepare(
                "SELECT active_container, due_at_ms, warning FROM harness_runner_stream_discard",
            )?
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))?
            .collect::<rusqlite::Result<_>>()
        };
        rig.runner.store.with_read(read).unwrap()
    };
    for (confirmed, taken_up) in [(false, true), (true, true), (true, false)] {
        let rig = Rig::new(true, [], false).await;
        rig.release().await;
        let container = rows(&rig)[0].0.clone().unwrap();
        let why = match taken_up {
            true => "retry limit reached",
            false => "refused",
        };
        let warning = format!("session.discard {why} for {}: unavailable", rig.session);
        rig.runner
            .store
            .with_conn_fenced(|tx| {
                tx.execute(
                    "UPDATE harness_runner_stream_discard SET confirmed=?1, due_at_ms=NULL,
                         warning=?2, active_container=CASE WHEN ?1 THEN NULL
                                                           ELSE active_container END",
                    params![confirmed, warning],
                )
            })
            .unwrap();
        take_up_stopped(&rig.runner.store).unwrap();
        let expected = match taken_up {
            true => (Some(container), Some(0), None),
            false => (None, None, Some(warning)),
        };
        assert_eq!(rows(&rig), [expected], "confirmed: {confirmed}");
    }
}

/// An agent that was deleted while neither its registry nor its backup could be reached for hours.
/// Each question goes on once an hour, with a warning until it is answered.
#[tokio::test(start_paused = true)]
async fn a_deleted_agents_stream_goes_also_after_an_outage_of_hours() {
    let replies = (0..20)
        .map(|_| Err(DoorError::new("unavailable", "test outage")))
        .chain([Ok(Resolution::Deleted), Ok(Resolution::Deleted)]);
    let rig = Rig::new(true, replies, false).await;
    let producer = rig.producer(crate::agent_data::STREAM_NAMING, None);
    let worker = rig.worker(&producer);
    let warned = || {
        worker.refresh_warning().unwrap();
        worker.warning.lock().unwrap().is_some()
    };
    rig.release().await;
    for failures in 1..=20 {
        assert_eq!(worker.one().await.unwrap(), Some(0));
        let delay = worker.one().await.unwrap().unwrap();
        assert_eq!(delay == LATE_RETRY_MS, failures >= 12, "{failures}");
        assert_eq!(warned(), failures >= 12, "{failures}");
        rig.advance(delay);
    }
    assert_eq!(worker.one().await.unwrap(), Some(0));
    assert!(!warned(), "the registry answers");
    assert_eq!(worker.one().await.unwrap(), Some(CONFIRM_MS));
    rig.advance(CONFIRM_MS);
    assert_eq!(worker.one().await.unwrap(), Some(0));
    assert_eq!(rig.calls().len(), 22);

    for failures in 1..=20 {
        rig.door
            .door
            .refuse_next("session.discard", "unavailable", Value::Null);
        assert_eq!(worker.one().await.unwrap(), Some(0));
        let delay = worker.one().await.unwrap().unwrap();
        assert_eq!(delay == LATE_RETRY_MS, failures >= 12, "{failures}");
        assert_eq!(warned(), failures >= 12, "{failures}");
        rig.advance(delay);
    }
    assert_eq!(worker.one().await.unwrap(), Some(0));
    assert_eq!(rig.discards(), vec![rig.container(); 21]);
    assert_eq!(worker.one().await.unwrap(), None);
    assert!(!warned());
}

#[tokio::test(start_paused = true)]
async fn invalid_resolve_request_stops_without_a_second_lookup() {
    let rig = Rig::new(
        true,
        [Err(DoorError::new("invalid_request", "test refusal"))],
        false,
    )
    .await;
    let producer = rig.producer(crate::agent_data::STREAM_NAMING, None);
    let worker = rig.worker(&producer);
    rig.release().await;
    assert_eq!(worker.one().await.unwrap(), Some(0));
    rig.advance(60_000);
    assert_eq!(worker.one().await.unwrap(), None);
    assert_eq!(rig.calls(), [AGENT]);
    assert!(rig.discards().is_empty());
}

/// The container of a sealed part is filled for one cut. It is emptied when that cut is over,
/// and not while another cut has begun to fill it again.
#[tokio::test(start_paused = true)]
async fn a_parts_container_is_emptied_only_when_no_cut_fills_it() {
    use crate::agent_data::parts;
    let rig = Rig::asking(false, false, [], false).await;
    let producer = rig.producer(crate::agent_data::STREAM_NAMING, None);
    let worker = rig.worker(&producer);
    let container = parts::container("p1.00000000000000aa.identity");
    let door = Door::new(rig.door.clone() as Arc<dyn Transport>);
    let end = door.admit(&container, 0, b"files").await.unwrap();
    let step = |cut: &str, step: &str| {
        rig.runner
            .store
            .with_conn_fenced(|tx| {
                tx.execute(
                    "INSERT INTO runner_move_cut VALUES (?1,'[]',?2)
                     ON CONFLICT(cut_id) DO UPDATE SET step=excluded.step",
                    params![cut, step],
                )?;
                match step {
                    "none" => parts::sending(tx, cut, &container),
                    _ => parts::discard_sent(tx, cut, 0).map(drop),
                }
            })
            .unwrap();
    };
    step("first", "none");
    step("first", "aborted");
    // The next move begins before the discard of the last one did.
    step("second", "none");
    assert_eq!(worker.one().await.unwrap(), Some(0));
    assert!(rig.discards().is_empty(), "a cut fills the container");
    assert_eq!(worker.one().await.unwrap(), Some(CONFIRM_MS));

    step("second", "released");
    rig.door
        .door
        .refuse_next("session.discard", "trim_cut_reserved", Value::Null);
    assert_eq!(worker.one().await.unwrap(), Some(0));
    let again = worker.one().await.unwrap().unwrap();
    assert!(again > 0, "Engram still needs the bytes for the cut");
    rig.advance(again);
    assert_eq!(worker.one().await.unwrap(), Some(0));
    assert_eq!(rig.discards(), vec![container.clone(); 2]);
    let (floor, bytes) = rig.door.door.stream(&container);
    assert_eq!((floor, bytes.len()), (end.durable_offset, 0));
    assert_eq!(worker.one().await.unwrap(), None);
}
