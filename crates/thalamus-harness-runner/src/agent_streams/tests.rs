//! The agent streams against the stand-in session door: frames, the cursor rule, the
//! resend after Engram loses bytes, pacing, snapshots with their checkpoint and trim,
//! Stop codes, a restored store, and rebuilding missing harness data.
use super::cursor::Position;
use super::door::{Door, DoorError, Offsets, Transport};
use super::frame::{self, Decoder, Kind};
use super::producer::{Driver, Head, Heads, Hosts, Parts};
use super::restore::Replay;
use super::sources::Source;
use super::stand_in::StandInDoor;
use super::*;
use serde_json::{json, Value};
use std::time::Duration;

pub(super) fn capture_log(run: impl FnOnce()) -> String {
    #[derive(Clone, Default)]
    struct Log(Arc<Mutex<Vec<u8>>>);
    impl std::io::Write for Log {
        fn write(&mut self, data: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(data);
            Ok(data.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let log = Log::default();
    let writer = log.clone();
    let subscriber = tracing_subscriber::fmt()
        .with_ansi(false)
        .with_writer(move || writer.clone())
        .finish();
    tracing::subscriber::with_default(subscriber, run);
    let bytes = std::mem::take(&mut *log.0.lock().unwrap());
    String::from_utf8(bytes).unwrap()
}

#[test]
fn personal_change_with_the_same_reference_never_reaches_the_managed_stream_inbox() {
    let root = crate::tests::module_data_dir();
    std::fs::create_dir(root.path().join("personal")).unwrap();
    let (managed, _) = crate::tests::open(&root.path().join("store.db"));
    let (personal, _) = crate::tests::open(&root.path().join("personal/personal.db"));
    let (inbox, _) = subscribe(&managed);
    note(&personal, "same-session", Change::Finished);
    assert!(inbox.lock().unwrap().is_empty());
    note(&managed, "same-session", Change::Finished);
    assert_eq!(
        *inbox.lock().unwrap(),
        [("same-session".into(), Change::Finished)]
    );
}

/// The sessions a test streams, changed as it goes.
#[derive(Default)]
struct FixedHeads(Mutex<Vec<Head>>);

#[async_trait::async_trait]
impl Heads for FixedHeads {
    async fn heads(&self) -> Result<Vec<Head>, crate::Error> {
        Ok(self.0.lock().unwrap().clone())
    }
}

impl restore::RestoreHeads for FixedHeads {
    fn head(&self, session_ref: &str) -> Option<Head> {
        self.0
            .lock()
            .unwrap()
            .iter()
            .find(|head| head.session_ref == session_ref)
            .cloned()
    }
}

/// A host whose OpenCode 2 session info is fixed.
struct FixedHosts(Mutex<Vec<u8>>, bool);

#[async_trait::async_trait]
impl Hosts for FixedHosts {
    async fn session_info(&self, _server: &str, _native: &str) -> Result<Option<Vec<u8>>, String> {
        Ok(Some(self.0.lock().unwrap().clone()))
    }
    async fn version(&self, head: &Head) -> Option<String> {
        if self.1 && matches!(head.source, Source::Records { .. }) {
            return None;
        }
        Some("test-1".into())
    }
}

struct Rig {
    dir: tempfile::TempDir,
    store: Arc<cortexkit_store::SqliteStore>,
    _ledger: crate::management::SharedLedger,
    door: Arc<StandInDoor>,
    heads: Arc<FixedHeads>,
    hosts: Arc<FixedHosts>,
    stops: Arc<Mutex<Vec<Option<String>>>>,
}

fn pacing() -> Pacing {
    Pacing {
        backoff_start: Duration::ZERO,
        backoff_max: Duration::ZERO,
        poll: Duration::ZERO,
        sweep: Duration::ZERO,
        ..Pacing::default()
    }
}

fn rig(door: StandInDoor) -> Rig {
    let dir = tempfile::tempdir().unwrap();
    let (store, ledger) = crate::tests::open(&dir.path().join("store.db"));
    Rig {
        dir,
        store,
        _ledger: ledger,
        door: Arc::new(door),
        heads: Arc::default(),
        hosts: Arc::new(FixedHosts(
            Mutex::new(br#"{"id":"ses_1","title":"t"}"#.to_vec()),
            false,
        )),
        stops: Arc::default(),
    }
}

impl Rig {
    fn driver(&self, pacing: Pacing, restored: bool) -> Driver {
        self.driver_with(self.door.clone(), pacing, restored)
    }

    fn driver_with(&self, door: Arc<dyn Transport>, pacing: Pacing, restored: bool) -> Driver {
        self.driver_with_naming(door, pacing, restored, ContainerNaming::Legacy)
    }

    fn driver_with_naming(
        &self,
        door: Arc<dyn Transport>,
        pacing: Pacing,
        restored: bool,
        naming: ContainerNaming,
    ) -> Driver {
        Driver::new(self.parts(door, pacing, restored, naming)).unwrap()
    }

    fn parts(
        &self,
        door: Arc<dyn Transport>,
        pacing: Pacing,
        restored: bool,
        naming: ContainerNaming,
    ) -> Parts {
        let stops = self.stops.clone();
        Parts {
            store: self.store.clone(),
            door,
            heads: self.heads.clone(),
            hosts: self.hosts.clone(),
            pacing,
            restored,
            naming,
            stops: Arc::new(move |reason| stops.lock().unwrap().push(reason)),
        }
    }

    /// A Pi-like session streaming the file `name` in the rig's folder.
    fn file_head(&self, session_ref: &str, name: &str, activity: u64) -> std::path::PathBuf {
        let path = self.dir.path().join(name);
        self.heads.0.lock().unwrap().push(Head {
            session_ref: session_ref.into(),
            harness: "pi".into(),
            native: name.into(),
            source: Source::File { path: path.clone() },
            project_root: self.dir.path().display().to_string(),
            last_activity: activity,
        });
        path
    }

    /// What the door's stream replays to, read from its floor.
    fn replay(&self, session_ref: &str) -> Replay {
        let (floor, bytes) = self.door.stream(&container_ref(session_ref));
        let mut replay = Replay::default();
        let mut decoder = Decoder::new(floor);
        for frame in decoder.feed(&bytes).unwrap() {
            replay.apply(frame).unwrap();
        }
        decoder.finish().unwrap();
        replay
    }

    fn stored(&self, session_ref: &str) -> cursor::Cursor {
        cursor::Cursors::open(self.store.clone())
            .unwrap()
            .load(session_ref)
            .unwrap()
            .unwrap()
    }
}

fn append(path: &std::path::Path, lines: &[&str]) {
    use std::io::Write;
    let mut file = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
        .unwrap();
    for line in lines {
        writeln!(file, "{line}").unwrap();
    }
}

const MOVE_HEAD: &str = "0123456789abcdef0123456789abcdef";
const LEGACY_HEAD: &str = "6456bbd9cd6b0fc67e282e96cc1389da";

#[test]
fn the_move_container_is_the_unmodified_session_reference() {
    assert_eq!(ContainerNaming::SessionRef.container(MOVE_HEAD), MOVE_HEAD);
    assert_eq!(ContainerNaming::Legacy.container(MOVE_HEAD), LEGACY_HEAD);
}

#[tokio::test]
async fn legacy_naming_preserves_the_hashed_container_and_bytes_for_rollback() {
    let rig = rig(StandInDoor::uploading());
    let path = rig.file_head(MOVE_HEAD, "head.jsonl", 1);
    append(&path, &[r#"{"first":1}"#]);
    let mut driver = rig.driver(pacing(), false);
    driver.settle().await;
    let (_, mut expected) = rig.door.stream(LEGACY_HEAD);
    assert!(!expected.is_empty());
    drop(driver);

    append(&path, &[r#"{"next":2}"#]);
    expected.extend(frame::encode(Kind::FileAppend, b"{\"next\":2}\n"));
    let mut driver =
        rig.driver_with_naming(rig.door.clone(), pacing(), false, ContainerNaming::Legacy);
    driver.settle().await;
    assert_eq!(rig.door.stream(LEGACY_HEAD), (0, expected));
    assert!(rig.door.records(MOVE_HEAD).is_empty());
    let head = rig.heads.0.lock().unwrap()[0].clone();
    let covers = rig.door.calls("session.cover");
    let mut refusal = driver.request_cover(head);
    assert_eq!(
        refusal.try_recv().unwrap().unwrap_err().code,
        producer::STREAM_NOT_READY
    );
    assert_eq!(rig.door.calls("session.cover"), covers);
}

#[tokio::test]
async fn the_session_ref_first_fill_resumes_from_its_own_cursor() {
    use std::io::Write;

    let rig = rig(StandInDoor::new());
    let path = rig.file_head(MOVE_HEAD, "head.jsonl", 1);
    append(&path, &[r#"{"first":true}"#]);
    let mut legacy = rig.driver(pacing(), false);
    legacy.settle().await;
    let legacy_bytes = rig.door.stream(LEGACY_HEAD);
    let legacy_cursor = rig.stored(MOVE_HEAD);
    drop(legacy);

    let payload = "x".repeat(MIB as usize - 32);
    let mut file = std::fs::OpenOptions::new()
        .append(true)
        .open(&path)
        .unwrap();
    for line in 0..36 {
        writeln!(file, "{{\"line\":{line},\"message\":\"{payload}\"}}").unwrap();
    }
    drop(file);

    // Keep the normal pass, steady window and admit cap, but reach the first-fill
    // window without writing a gigabyte to the stand-in door.
    let paced = Pacing {
        first_fill_window: 12 * MIB,
        first_fill_total: 24 * MIB,
        ..pacing()
    };
    let open = || {
        rig.driver_with_naming(
            rig.door.clone(),
            paced.clone(),
            false,
            ContainerNaming::SessionRef,
        )
    };
    let started = std::time::Instant::now();
    let mut named = open();
    assert!(named.round().await);
    let before = named.cursors().load(MOVE_HEAD).unwrap().unwrap();
    let before_admits = rig.door.records(MOVE_HEAD);
    assert!(before.end > 0 && before.end < paced.first_fill_window);
    assert_eq!(before.first_fill_end, None);
    drop(named);

    let mut named = open();
    assert!(named.round().await);
    let resumed = rig.door.records(MOVE_HEAD);
    assert_eq!(&resumed[..before_admits.len()], before_admits);
    assert_eq!(resumed[before_admits.len()].0, before.end);
    let first_cover_at = resumed.last().unwrap().1;
    assert!(first_cover_at >= paced.first_fill_window);
    assert!(
        first_cover_at <= paced.first_fill_window + paced.pass_budget + frame::HEADER_LEN as u64
    );

    named.round().await;
    let after_window = named.cursors().load(MOVE_HEAD).unwrap().unwrap();
    assert!(
        after_window.covered,
        "the first pacing window was not covered"
    );
    assert_eq!(after_window.first_fill_end, None);
    let head = rig.heads.0.lock().unwrap()[0].clone();
    let covers = rig.door.calls("session.cover");
    let mut refusal = named.request_cover(head.clone());
    assert_eq!(
        refusal.try_recv().unwrap().unwrap_err().code,
        producer::STREAM_NOT_READY
    );
    assert_eq!(rig.door.calls("session.cover"), covers);

    let mut rounds = 3;
    while named.cursor(MOVE_HEAD).unwrap().first_fill_end.is_none() {
        assert!(rounds < 16, "the session-ref fill did not finish");
        rig.door.upload(MOVE_HEAD, None);
        named.round().await;
        rounds += 1;
    }
    let complete = named.cursors().load(MOVE_HEAD).unwrap().unwrap();
    assert_eq!(complete.first_fill_end, Some(complete.end));
    assert_eq!(complete.cloud, complete.end);
    let admits = rig.door.records(MOVE_HEAD);
    let max_admit = admits.iter().map(|(start, end)| end - start).max().unwrap();
    assert!(max_admit <= door::PAYLOAD_CAP as u64);
    eprintln!("session-ref fill: {} framed bytes, {rounds} rounds, {} admits, largest {max_admit} bytes, first cover at {first_cover_at} bytes (window {} bytes), {:?} through a stand-in door", complete.end, admits.len(), paced.first_fill_window, started.elapsed());

    let (floor, bytes) = rig.door.stream(MOVE_HEAD);
    let mut decoder = Decoder::new(floor);
    let mut replay = Replay::default();
    for frame in decoder.feed(&bytes).unwrap() {
        replay.apply(frame).unwrap();
    }
    decoder.finish().unwrap();
    assert_eq!(replay.file, std::fs::read(path).unwrap());
    let proof = named.request_cover(head);
    named.settle().await;
    let sealed = proof.await.unwrap().unwrap();
    assert_eq!(
        (sealed.end, sealed.digest),
        (complete.end, hash::digest_hex(&bytes))
    );
    assert_eq!(rig.door.stream(LEGACY_HEAD), legacy_bytes);
    assert_eq!(rig.stored(MOVE_HEAD), legacy_cursor);
}

#[tokio::test]
async fn restore_prefers_the_new_backup_only_after_the_first_fill() {
    let rig = rig(StandInDoor::uploading());
    let path = rig.file_head(MOVE_HEAD, "head.jsonl", 1);
    append(&path, &[r#"{"legacy":1}"#]);
    let mut legacy = rig.driver(pacing(), false);
    legacy.settle().await;
    drop(legacy);
    std::fs::remove_file(&path).unwrap();
    let mut named = rig.driver_with_naming(
        rig.door.clone(),
        pacing(),
        false,
        ContainerNaming::SessionRef,
    );
    named.round().await;
    assert!(rig.door.records(MOVE_HEAD).is_empty());
    assert_eq!(
        named
            .cursors()
            .load(MOVE_HEAD)
            .unwrap()
            .unwrap()
            .first_fill_end,
        None
    );

    let restorer = Restorer {
        door: Door::new(rig.door.clone() as Arc<dyn Transport>),
        cursors: Arc::new(cursor::Cursors::open(rig.store.clone()).unwrap()),
        move_cursors: None,
        heads: rig.heads.clone(),
        journals: None,
        opencode2: None,
        residence: Default::default(),
    }
    .with_move_cursors(rig.store.clone())
    .unwrap();
    let request = || RestoreRequest {
        dry_run: false,
        sessions: Some(vec![MOVE_HEAD.into()]),
    };
    let result = restorer.run(request()).await.unwrap();
    assert_eq!(result["sessions"][0]["action"], "rebuilt");
    assert_eq!(std::fs::read(&path).unwrap(), b"{\"legacy\":1}\n");

    append(&path, &[r#"{"named":2}"#]);
    named.settle().await;
    let expected = std::fs::read(&path).unwrap();
    std::fs::remove_file(&path).unwrap();
    let result = restorer.run(request()).await.unwrap();
    assert_eq!(result["sessions"][0]["action"], "rebuilt");
    assert_eq!(std::fs::read(path).unwrap(), expected);
}

#[tokio::test]
async fn prepare_refuses_to_seal_a_missing_file_for_pi_and_claude_code() {
    for harness in [crate::runner::host::PI, crate::runner::host::CLAUDE_CODE] {
        let rig = rig(StandInDoor::uploading());
        let path = rig.file_head(MOVE_HEAD, "head.jsonl", 1);
        rig.heads.0.lock().unwrap()[0].harness = harness.into();
        let head = rig.heads.0.lock().unwrap()[0].clone();
        append(&path, &[r#"{"already_streamed":1}"#]);
        let mut named = rig.driver_with_naming(
            rig.door.clone(),
            pacing(),
            false,
            ContainerNaming::SessionRef,
        );
        named.settle().await;
        let original = rig.door.stream(MOVE_HEAD);
        assert!(!original.1.is_empty(), "{harness} was never streamed");
        assert!(named.cursor(MOVE_HEAD).unwrap().first_fill_end.is_some());

        append(&path, &[r#"{"unstreamed_tail":2}"#]);
        let history = std::fs::read(&path).unwrap();
        std::fs::remove_file(&path).unwrap();
        let covers = rig.door.calls("session.cover");
        let proof = named.request_cover(head.clone());
        named.settle().await;
        let refusal = proof
            .await
            .unwrap()
            .expect_err("prepare sealed a stale stream");
        assert_eq!(refusal.code, "stream_source_missing", "{harness}");
        assert_eq!(rig.door.calls("session.cover"), covers, "{harness}");
        assert_eq!(rig.door.stream(MOVE_HEAD), original, "{harness}");
        assert!(named.stopped(MOVE_HEAD).is_none(), "{harness}");

        // The refusal doesn't stop the backup producer or prevent a later move.
        std::fs::write(path, history).unwrap();
        let proof = named.request_cover(head);
        named.settle().await;
        assert!(
            proof.await.unwrap().unwrap().end > original.1.len() as u64,
            "{harness}"
        );
    }
}

/// Bytes waiting for their upload hold back a backup, never a move.
#[tokio::test]
async fn a_move_takes_the_whole_tail_while_the_cloud_copy_stands_still() {
    let rig = rig(StandInDoor::new());
    let path = rig.file_head(MOVE_HEAD, "head.jsonl", 1);
    append(&path, &[r#"{"already_streamed":1}"#]);
    let windows = Pacing {
        steady_window: 1_000,
        steady_total: 1_500,
        pass_budget: 300,
        ..pacing()
    };
    let window = windows.steady_window;
    let naming = ContainerNaming::SessionRef;
    let mut driver = rig.driver_with_naming(rig.door.clone(), windows, false, naming);
    driver.settle().await;
    let covers = rig.door.calls("session.cover");

    let line = "x".repeat(99);
    for _ in 0..100 {
        append(&path, &[&line]);
    }
    driver.settle().await;
    let held = driver.cursor(MOVE_HEAD).unwrap();
    assert!(
        held.end < 100 * 100,
        "the backup didn't wait for its upload"
    );

    let head = rig.heads.0.lock().unwrap()[0].clone();
    let proof = driver.request_cover(head);
    driver.settle().await;
    let proof = proof.await.unwrap().unwrap();
    let cursor = driver.cursor(MOVE_HEAD).unwrap();
    assert_eq!(proof.end, cursor.end);
    assert!(cursor.end - cursor.cloud > 5 * window);
    assert_eq!(rig.door.calls("session.cover"), covers);
}

enum WatchEvent {
    Notices(Vec<Offsets>),
    End(&'static str),
}

type WatchControl = (WatchEvent, tokio::sync::oneshot::Sender<()>);

struct TestWatch {
    container: String,
    events: tokio::sync::mpsc::UnboundedSender<WatchControl>,
}

impl TestWatch {
    async fn deliver(&self, event: WatchEvent) {
        let (done, delivered) = tokio::sync::oneshot::channel();
        self.events.send((event, done)).unwrap();
        delivered.await.unwrap();
    }
}

struct WatchingDoor {
    inner: Arc<StandInDoor>,
    opened: tokio::sync::mpsc::UnboundedSender<TestWatch>,
}

#[async_trait::async_trait]
impl Transport for WatchingDoor {
    async fn call(&self, method: &str, params: Value) -> Result<Value, DoorError> {
        self.inner.call(method, params).await
    }

    async fn follow_offsets(
        &self,
        container: &str,
        notice: &(dyn Fn(Offsets) + Send + Sync),
    ) -> DoorError {
        let (events, mut incoming) = tokio::sync::mpsc::unbounded_channel();
        self.opened
            .send(TestWatch {
                container: container.into(),
                events,
            })
            .unwrap();
        while let Some((event, done)) = incoming.recv().await {
            match event {
                WatchEvent::Notices(offsets) => {
                    for offsets in offsets {
                        notice(offsets);
                    }
                    done.send(()).unwrap();
                }
                WatchEvent::End(code) => {
                    done.send(()).unwrap();
                    return DoorError::new(code, "the test watch ended");
                }
            }
        }
        DoorError::new("unavailable", "the test watch closed")
    }
}

impl Rig {
    fn watching_driver(
        &self,
        pacing: Pacing,
    ) -> (Driver, tokio::sync::mpsc::UnboundedReceiver<TestWatch>) {
        let (opened, watches) = tokio::sync::mpsc::unbounded_channel();
        let door = Arc::new(WatchingDoor {
            inner: self.door.clone(),
            opened,
        });
        (self.driver_with(door, pacing, false), watches)
    }
}

async fn next_watch(watches: &mut tokio::sync::mpsc::UnboundedReceiver<TestWatch>) -> TestWatch {
    tokio::time::timeout(Duration::from_secs(1), watches.recv())
        .await
        .expect("the stream opened an offsets watch")
        .unwrap()
}

fn watch_pacing() -> Pacing {
    Pacing {
        steady_window: 300,
        pass_budget: 300,
        sweep: Duration::ZERO,
        ..Pacing::default()
    }
}

fn watch_offsets(durable_offset: u64, cloud_offset: u64) -> Offsets {
    Offsets {
        durable_offset,
        cloud_offset,
        cloud_backup: true,
    }
}

fn append_watch_lines(path: &std::path::Path, n: usize) {
    let line = "x".repeat(99);
    for _ in 0..n {
        append(path, &[&line]);
    }
}

#[tokio::test(start_paused = true)]
async fn offsets_watch_uses_only_the_latest_notice_and_closes_when_caught_up() {
    let rig = rig(StandInDoor::new());
    let path = rig.file_head("s1", "s1.jsonl", 1);
    append(&path, &["initial"]);
    let (mut driver, mut watches) = rig.watching_driver(watch_pacing());
    driver.settle().await;
    assert!(
        watches.try_recv().is_err(),
        "caught-up streams need no watch"
    );
    let covered = rig.stored("s1").cloud;
    append_watch_lines(&path, 4);
    driver.settle().await;
    let watch = next_watch(&mut watches).await;
    assert_eq!(watch.container, container_ref("s1"));
    let full = rig.stored("s1").end;
    assert!(full - covered >= 300);

    // A stale notice and a coalesced-out notice must not rewind the cursor or
    // release the window. Only the final snapshot is current.
    watch
        .deliver(WatchEvent::Notices(vec![
            watch_offsets(full, full),
            watch_offsets(covered, covered),
        ]))
        .await;
    driver.settle().await;
    assert_eq!(rig.stored("s1").end, full);
    assert_eq!(rig.stored("s1").cloud, covered);
    assert_eq!(rig.door.calls("session.offsets"), 0);

    // An enrollment change can release room even with a zero cloud offset.
    watch
        .deliver(WatchEvent::Notices(vec![Offsets {
            cloud_backup: false,
            ..watch_offsets(full, 0)
        }]))
        .await;
    driver.settle().await;
    assert_eq!(rig.stored("s1").cloud, full);
    assert_eq!(rig.replay("s1").file, std::fs::read(&path).unwrap());
    tokio::time::timeout(Duration::from_secs(1), watch.events.closed())
        .await
        .unwrap();
    tokio::time::advance(Duration::from_secs(60)).await;
    driver.settle().await;
    assert_eq!(rig.door.calls("session.offsets"), 0);
}

#[tokio::test(start_paused = true)]
async fn offsets_watch_end_polls_immediately_and_reopens_with_backoff() {
    let rig = rig(StandInDoor::new());
    let path = rig.file_head("s1", "s1.jsonl", 1);
    append(&path, &["initial"]);
    let (mut driver, mut watches) = rig.watching_driver(watch_pacing());
    driver.settle().await;
    let covered = rig.stored("s1").cloud;
    append_watch_lines(&path, 14);
    driver.settle().await;
    let watch = next_watch(&mut watches).await;
    let full = rig.stored("s1").end;
    watch
        .deliver(WatchEvent::Notices(vec![watch_offsets(full, covered)]))
        .await;
    driver.round().await;
    assert_eq!(rig.door.calls("session.offsets"), 0);

    rig.door.upload(&watch.container, None);
    watch.deliver(WatchEvent::End("unavailable")).await;
    driver.settle().await;
    assert_eq!(rig.door.calls("session.offsets"), 1);
    assert!(rig.stored("s1").end > full, "the poll released pacing");
    assert!(
        watches.try_recv().is_err(),
        "do not reopen before the first backoff"
    );

    tokio::time::advance(Duration::from_secs(1)).await;
    driver.round().await;
    let reopened = next_watch(&mut watches).await;
    assert_eq!(reopened.container, watch.container);
    // Refusal before the initial notice keeps the normal poll schedule and
    // doubles the reopen delay, instead of hammering an older Engram.
    reopened.deliver(WatchEvent::End("unknown_operation")).await;
    driver.settle().await;
    tokio::time::advance(Duration::from_secs(1)).await;
    driver.settle().await;
    assert_eq!(rig.door.calls("session.offsets"), 1);
    assert!(watches.try_recv().is_err());
    tokio::time::advance(Duration::from_secs(1)).await;
    driver.round().await;
    assert_eq!(next_watch(&mut watches).await.container, watch.container);
}

#[tokio::test(start_paused = true)]
async fn offsets_watch_silence_uses_a_slow_backstop() {
    let rig = rig(StandInDoor::new());
    let path = rig.file_head("s1", "s1.jsonl", 1);
    append(&path, &["initial"]);
    let (mut driver, mut watches) = rig.watching_driver(watch_pacing());
    driver.settle().await;
    let covered = rig.stored("s1").cloud;
    append_watch_lines(&path, 4);
    driver.settle().await;
    let watch = next_watch(&mut watches).await;
    let full = rig.stored("s1").end;
    watch
        .deliver(WatchEvent::Notices(vec![watch_offsets(full, covered)]))
        .await;
    rig.door.upload(&watch.container, None);
    tokio::time::advance(Duration::from_secs(59)).await;
    driver.settle().await;
    assert_eq!(rig.door.calls("session.offsets"), 0);
    assert_eq!(rig.stored("s1").end, full);
    tokio::time::advance(Duration::from_secs(1)).await;
    driver.settle().await;
    assert_eq!(rig.door.calls("session.offsets"), 1);
    assert_eq!(rig.replay("s1").file, std::fs::read(&path).unwrap());
}

#[tokio::test(start_paused = true)]
async fn offsets_watch_drives_retention_without_polling() {
    let rig = rig(StandInDoor::new());
    let path = rig.file_head("s1", "s1.jsonl", 1);
    append(&path, &["initial"]);
    let (mut driver, mut watches) = rig.watching_driver(watch_pacing());
    driver.settle().await;
    let start = rig.stored("s1").end;
    std::fs::write(&path, b"rewritten\n").unwrap();
    driver.settle().await;
    let watch = next_watch(&mut watches).await;
    let end = rig.stored("s1").end;
    assert!(end > start);
    watch
        .deliver(WatchEvent::Notices(vec![watch_offsets(end, start)]))
        .await;
    tokio::time::advance(Duration::from_secs(5)).await;
    driver.settle().await;
    assert_eq!(rig.door.calls("session.offsets"), 0);
    assert_eq!(rig.door.calls("session.trim"), 0);
    rig.door.upload(&watch.container, None);
    watch
        .deliver(WatchEvent::Notices(vec![watch_offsets(end, end)]))
        .await;
    driver.settle().await;
    assert_eq!(rig.door.calls("session.offsets"), 0);
    assert_eq!(rig.door.calls("session.trim"), 1);
    assert_eq!(rig.replay("s1").file, b"rewritten\n");
}

#[tokio::test(start_paused = true)]
async fn offsets_watch_handoff_stops_without_polling_or_reopening() {
    let rig = rig(StandInDoor::new());
    let path = rig.file_head("s1", "s1.jsonl", 1);
    append(&path, &["initial"]);
    let (mut driver, mut watches) = rig.watching_driver(watch_pacing());
    driver.settle().await;
    let covered = rig.stored("s1").cloud;
    append_watch_lines(&path, 4);
    driver.settle().await;
    let watch = next_watch(&mut watches).await;
    let full = rig.stored("s1").end;
    watch
        .deliver(WatchEvent::Notices(vec![watch_offsets(full, covered)]))
        .await;
    watch.deliver(WatchEvent::End("container_handed_off")).await;
    driver.settle().await;
    assert_eq!(driver.stopped("s1").unwrap().0, "container_handed_off");
    tokio::time::advance(Duration::from_secs(60)).await;
    driver.settle().await;
    assert_eq!(rig.door.calls("session.offsets"), 0);
    assert!(watches.try_recv().is_err());
}

#[tokio::test(start_paused = true)]
async fn offsets_watch_overflow_polls_until_a_shared_route_slot_frees() {
    let rig = rig(StandInDoor::new());
    let paths: Vec<_> = (1..=25)
        .map(|n| {
            let path = rig.file_head(&format!("s{n}"), &format!("s{n}.jsonl"), n);
            append(&path, &["initial"]);
            path
        })
        .collect();
    let (mut driver, mut watches) = rig.watching_driver(watch_pacing());
    driver.settle().await;
    for path in paths {
        append_watch_lines(&path, 4);
    }
    driver.settle().await;
    let mut watched = Vec::new();
    for _ in 0..24 {
        watched.push(next_watch(&mut watches).await);
    }
    assert!(watched
        .iter()
        .all(|watch| watch.container != container_ref("s1")));
    assert!(watches.try_recv().is_err());
    assert_eq!(rig.door.calls("session.offsets"), 1);

    let freed = watched
        .iter()
        .find(|watch| watch.container == container_ref("s25"))
        .unwrap();
    let end = rig.stored("s25").end;
    rig.door.upload(&freed.container, None);
    freed
        .deliver(WatchEvent::Notices(vec![watch_offsets(end, end)]))
        .await;
    driver.settle().await;
    assert_eq!(
        next_watch(&mut watches).await.container,
        container_ref("s1")
    );
    assert_eq!(rig.door.calls("session.offsets"), 1);
}

#[test]
fn frames_decode_across_any_page_split_and_refuse_what_they_cant_place() {
    let frames = [
        (Kind::Header, b"{\"format\":1}".to_vec()),
        (Kind::FileAppend, vec![b'x'; 70]),
        (Kind::RecordPut, Vec::new()),
        (Kind::RecordSnapshot, b"{}".to_vec()),
    ];
    let bytes: Vec<u8> = frames
        .iter()
        .flat_map(|(kind, payload)| frame::encode(*kind, payload))
        .collect();
    assert_eq!(&bytes[..4], b"TAS1");
    assert_eq!(bytes[4], 1);
    assert_eq!(&bytes[5..8], &[0, 0, 0]);
    assert_eq!(u64::from_be_bytes(bytes[8..16].try_into().unwrap()), 12);
    for page in [1, 3, 16, 17, 64, bytes.len()] {
        let mut decoder = Decoder::new(0);
        let mut decoded = Vec::new();
        for chunk in bytes.chunks(page) {
            decoded.extend(decoder.feed(chunk).unwrap());
        }
        decoder.finish().unwrap();
        let got: Vec<(Kind, Vec<u8>)> = decoded
            .into_iter()
            .map(|frame| (frame.kind, frame.payload))
            .collect();
        assert_eq!(got, frames.to_vec(), "page size {page}");
    }
    let mut bad = bytes.clone();
    bad[0] = b'X';
    assert_eq!(
        Decoder::new(0).feed(&bad).unwrap_err().code(),
        "agent_stream_unknown_magic"
    );
    let mut bad = bytes.clone();
    bad[4] = 200;
    assert_eq!(
        Decoder::new(0).feed(&bad).unwrap_err().code(),
        "agent_stream_unknown_kind"
    );
    let mut bad = bytes.clone();
    bad[6] = 1;
    assert_eq!(
        Decoder::new(0).feed(&bad).unwrap_err().code(),
        "agent_stream_reserved_byte"
    );
    let mut decoder = Decoder::new(0);
    decoder.feed(&bytes[..20]).unwrap();
    assert_eq!(
        decoder.finish().unwrap_err().code(),
        "agent_stream_truncated"
    );
    // A stream read from a trimmed floor starts its offsets there.
    let mut decoder = Decoder::new(1000);
    assert_eq!(decoder.feed(&bytes).unwrap()[1].start, 1000 + 16 + 12);
}

#[test]
fn a_container_is_the_labelled_hash_of_the_session_ref() {
    use sha2::{Digest, Sha256};
    let reference = "thalamus-harness:pi:ses_1";
    let mut hasher = Sha256::new();
    hasher.update(b"thalamus-agent-stream/v1\0thalamus-harness:pi:ses_1");
    assert_eq!(
        container_ref(reference),
        door::hex(&hasher.finalize()[..16])
    );
    assert_eq!(container_ref(reference).len(), 32);
    assert_ne!(
        container_ref(reference),
        container_ref("thalamus-harness:pi:ses_2")
    );
}

/// The cursor moves only in the transaction recording a successful admit: a refused
/// admit leaves the stored end at Engram's, and the next admit goes on from there.
#[tokio::test]
async fn the_cursor_moves_only_with_a_successful_admit() {
    let rig = rig(StandInDoor::uploading());
    let path = rig.file_head("s1", "s1.jsonl", 1);
    let container = container_ref("s1");
    append(&path, &["{\"n\":1}", "{\"n\":2}"]);
    let mut driver = rig.driver(pacing(), false);
    driver.settle().await;
    let first = rig.stored("s1");
    assert_eq!(first.end, rig.door.stream(&container).1.len() as u64);
    assert!(first.end > 0);

    append(&path, &["{\"n\":3}"]);
    rig.door
        .refuse_next("session.admit", "unavailable", serde_json::Value::Null);
    driver.round().await;
    // Refused: Engram's end and the stored cursor are where they were.
    assert_eq!(rig.door.stream(&container).1.len() as u64, first.end);
    assert_eq!(rig.stored("s1").end, first.end);
    assert_eq!(rig.stored("s1").position, first.position);

    driver.settle().await;
    let after = rig.stored("s1");
    assert_eq!(after.end, rig.door.stream(&container).1.len() as u64);
    assert!(after.end > first.end);
    assert_eq!(rig.replay("s1").file, std::fs::read(&path).unwrap());
    assert_eq!(driver.cursor("s1").unwrap(), after);
}

#[tokio::test(start_paused = true)]
async fn backup_waits_before_retrying_engram_restore_recovery() {
    let rig = rig(StandInDoor::uploading());
    let path = rig.file_head("s1", "s1.jsonl", 1);
    append(&path, &["{\"n\":1}"]);
    let mut driver = rig.driver(pacing(), false);
    rig.door.refuse_next(
        "session.admit",
        "restore_recovery_pending",
        serde_json::Value::Null,
    );
    driver.settle().await;
    assert_eq!(driver.stopped("s1"), None);
    assert_eq!(rig.door.calls("session.admit"), 1);
    tokio::time::advance(Duration::from_secs(299)).await;
    driver.settle().await;
    assert_eq!(rig.door.calls("session.admit"), 1);
    tokio::time::advance(Duration::from_secs(1)).await;
    driver.settle().await;
    assert_eq!(rig.replay("s1").file, std::fs::read(path).unwrap());
}

/// Engram's database was repaired, and it holds less of the chat than any end that the producer
/// remembers. The producer reads back what is left, and sends the rest again.
#[tokio::test]
async fn a_stream_goes_on_when_engram_holds_less_than_any_end_it_remembers() {
    for cloud in [false, true] {
        for keep_first in [false, true] {
            let door = || match cloud {
                true => StandInDoor::uploading(),
                false => StandInDoor::without_backup(),
            };
            let container = container_ref("s1");

            let rig = rig(door());
            let path = rig.file_head("s1", "s1.jsonl", 1);
            let mut driver = rig.driver(pacing(), false);
            let mut ends = Vec::new();
            for line in ["{\"a\":1}", "{\"b\":2}", "{\"c\":3}"] {
                append(&path, &[line]);
                driver.settle().await;
                ends.push(rig.stored("s1").end);
            }
            let left = if keep_first { ends[0] } else { 0 };
            rig.door.fall_back(&container, left);
            append(&path, &["{\"d\":4}"]);
            driver.settle().await;
            assert_eq!(driver.stopped("s1"), None, "{cloud} {keep_first}");
            assert_eq!(rig.replay("s1").file, std::fs::read(&path).unwrap());

            let (rig, db) = record_rig_with(door(), "s1");
            let mut driver = rig.driver(pacing(), false);
            let mut ends = Vec::new();
            for n in 1..=3 {
                db.put(
                    &format!("msg_{n}"),
                    "user",
                    n,
                    10 + n,
                    r#"{"text":"sample"}"#,
                );
                note(&rig.store, "s1", Change::Finished);
                driver.settle().await;
                ends.push(rig.stored("s1").end);
            }
            let left = if keep_first { ends[0] } else { 0 };
            rig.door.fall_back(&container, left);
            db.put("msg_4", "user", 4, 14, r#"{"text":"sample"}"#);
            note(&rig.store, "s1", Change::Finished);
            driver.settle().await;
            assert_eq!(driver.stopped("s1"), None, "{cloud} {keep_first}");
            assert_eq!(rig.replay("s1").records, db.expected());
        }
    }
}

/// Engram loses admitted bytes its cloud copy didn't hold. The producer checks Engram's
/// digest at its end against the hash state recorded there, and derives the missing
/// frames again from the file: the stream ends up holding the file exactly.
#[tokio::test]
async fn bytes_engram_lost_are_resent_from_its_end() {
    let rig = rig(StandInDoor::new());
    let path = rig.file_head("s1", "s1.jsonl", 1);
    let container = container_ref("s1");
    append(&path, &["{\"a\":1}"]);
    let mut driver = rig.driver(pacing(), false);
    driver.settle().await;
    // The first fill was covered: the cloud holds it.
    let covered = rig.stored("s1");
    assert!(covered.covered);
    assert_eq!(covered.cloud, covered.end);

    append(&path, &["{\"b\":2}"]);
    driver.settle().await;
    let through_b = rig.stored("s1").end;
    rig.door.upload(&container, Some(through_b));
    append(&path, &["{\"c\":3}"]);
    driver.settle().await;
    append(&path, &["{\"d\":4}"]);
    driver.settle().await;
    let before = rig.stored("s1").end;
    assert!(before > through_b);

    // Engram loses everything past its cloud copy, then a new line arrives.
    rig.door.lose_unconfirmed(&container);
    assert_eq!(rig.door.stream(&container).1.len() as u64, through_b);
    append(&path, &["{\"e\":5}"]);
    driver.settle().await;

    assert_eq!(driver.stopped("s1"), None);
    assert_eq!(rig.replay("s1").file, std::fs::read(&path).unwrap());
    assert_eq!(
        rig.stored("s1").end,
        rig.door.stream(&container).1.len() as u64
    );
}

/// Engram's end below ours that is no frame end this stream recorded, or whose digest
/// isn't the one recorded there, stops the stream by name; nothing is admitted at a
/// guessed offset.
#[tokio::test]
async fn an_engram_end_the_stream_cant_verify_stops_it_by_name() {
    let rig = rig(StandInDoor::new());
    let path = rig.file_head("s1", "s1.jsonl", 1);
    let container = container_ref("s1");
    append(&path, &["{\"a\":1}"]);
    let mut driver = rig.driver(pacing(), false);
    driver.settle().await;
    append(&path, &["{\"b\":2}"]);
    driver.settle().await;
    // Corrupt the hash state recorded for the cloud's end.
    let cursors = cursor::Cursors::open(rig.store.clone()).unwrap();
    let mut stored = rig.stored("s1");
    let cloud = stored.cloud;
    for entry in &mut stored.unconfirmed {
        if entry.end == cloud {
            let mut state = hash::State::default();
            state.update(b"something else");
            entry.hash = hash::save(&state);
        }
    }
    cursors.rewound(&stored).unwrap();
    let mut driver = rig.driver(pacing(), false);
    rig.door.lose_unconfirmed(&container);
    append(&path, &["{\"c\":3}"]);
    driver.settle().await;
    assert_eq!(
        driver.stopped("s1").map(|(code, _)| code).as_deref(),
        Some("agent_stream_digest_mismatch")
    );
    assert_eq!(rig.door.stream(&container).1.len() as u64, cloud);
}

/// A first fill admits up to its own window past the cloud, within the first-fill total,
/// then covers once; after that the stream keeps to the steady window, polling
/// `session.offsets` while it is full, and all steady streams keep to the steady total.
#[tokio::test]
async fn first_fill_and_steady_windows_hold_and_a_first_fill_covers_once() {
    let rig = rig(StandInDoor::new());
    let a = rig.file_head("a", "a.jsonl", 2);
    let b = rig.file_head("b", "b.jsonl", 1);
    let line = "x".repeat(99);
    for _ in 0..100 {
        append(&a, &[&line]);
        append(&b, &[&line]);
    }
    let windows = Pacing {
        steady_window: 1_000,
        steady_total: 1_500,
        first_fill_window: 4_000,
        first_fill_total: 6_000,
        pass_budget: 300,
        ..pacing()
    };
    let frame = 300 + frame::HEADER_LEN as u64;
    let mut driver = rig.driver(windows.clone(), false);
    // The newest session fills first, up to its window, and covers once.
    let mut rounds = 0;
    while rig.door.calls("session.cover") == 0 {
        driver.round().await;
        let ahead = rig.stored("a").end - rig.stored("a").cloud;
        assert!(ahead <= windows.first_fill_window + frame, "{ahead}");
        rounds += 1;
        assert!(rounds < 1000);
    }
    assert!(rig.stored("a").end >= windows.first_fill_window);
    driver.round().await;
    assert!(rig.stored("a").covered);
    assert_eq!(rig.door.calls("session.cover"), 1);
    // Both streams go on until they are caught up or full; neither covers twice.
    driver.settle().await;
    for key in ["a", "b"] {
        let stored = rig.stored(key);
        assert!(stored.covered, "{key}");
        assert!(
            stored.end - stored.cloud <= windows.steady_window + frame,
            "{key}: {}",
            stored.end - stored.cloud
        );
    }
    assert_eq!(rig.door.calls("session.cover"), 2);
    let total: u64 = ["a", "b"]
        .iter()
        .map(|key| rig.stored(key).end - rig.stored(key).cloud)
        .sum();
    assert!(total <= windows.steady_total + frame, "{total}");
    // While full, the streams poll offsets; once the cloud catches up they go on, and
    // never cover again.
    let polls = rig.door.calls("session.offsets");
    driver.round().await;
    assert!(rig.door.calls("session.offsets") > polls);
    for _ in 0..100 {
        rig.door.upload(&container_ref("a"), None);
        rig.door.upload(&container_ref("b"), None);
        driver.settle().await;
    }
    assert_eq!(rig.replay("a").file, std::fs::read(&a).unwrap());
    assert_eq!(rig.replay("b").file, std::fs::read(&b).unwrap());
    assert_eq!(rig.door.calls("session.cover"), 2);
}

/// On a computer without cloud backup Engram keeps the stream locally only, and its
/// `cloudOffset` stays at zero. The stream still goes out whole: it paces against the
/// local end instead of a cloud that never catches up, and a snapshot's checkpoint
/// refused `cloud_backup_off` drops that snapshot's retention without stopping it.
#[tokio::test]
async fn without_cloud_backup_the_stream_goes_out_whole_and_skips_retention() {
    let rig = rig(StandInDoor::without_backup());
    let path = rig.file_head("s1", "s1.jsonl", 1);
    let line = "x".repeat(99);
    for _ in 0..100 {
        append(&path, &[&line]);
    }
    let windows = Pacing {
        steady_window: 1_000,
        steady_total: 1_500,
        first_fill_window: 4_000,
        first_fill_total: 6_000,
        pass_budget: 300,
        ..pacing()
    };
    let frame = 300 + frame::HEADER_LEN as u64;
    let mut driver = rig.driver(windows.clone(), false);
    driver.settle().await;
    assert!(driver.stopped("s1").is_none(), "{:?}", driver.stopped("s1"));
    assert_eq!(rig.replay("s1").file, std::fs::read(&path).unwrap());
    let stored = rig.stored("s1");
    assert!(
        stored.end - stored.cloud <= windows.steady_window + frame,
        "{} ahead of what Engram holds",
        stored.end - stored.cloud
    );
    std::fs::write(&path, b"{\"rewritten\":true}\n").unwrap();
    driver.settle().await;
    assert!(driver.stopped("s1").is_none(), "{:?}", driver.stopped("s1"));
    assert_eq!(rig.door.calls("session.checkpoint"), 1);
    assert_eq!(rig.door.calls("session.trim"), 0);
    assert_eq!(rig.stored("s1").retention, None);
    assert_eq!(rig.replay("s1").file, b"{\"rewritten\":true}\n");
}

/// A first fill whose session is smaller than its window covers when it is fully
/// admitted, once; later lines go out under the steady window without another cover.
#[tokio::test]
async fn a_small_first_fill_covers_once_when_fully_admitted() {
    let rig = rig(StandInDoor::new());
    let path = rig.file_head("s1", "s1.jsonl", 1);
    append(&path, &["{\"a\":1}", "{\"b\":2}"]);
    let mut driver = rig.driver(pacing(), false);
    driver.settle().await;
    assert_eq!(rig.door.calls("session.cover"), 1);
    let stored = rig.stored("s1");
    assert!(stored.covered);
    assert_eq!(stored.cloud, stored.end);
    for n in 0..5 {
        append(&path, &[&format!("{{\"n\":{n}}}")]);
        driver.settle().await;
    }
    assert_eq!(rig.door.calls("session.cover"), 1);
    assert_eq!(rig.replay("s1").file, std::fs::read(&path).unwrap());
}

/// A rewritten file goes out whole as a `file_snapshot` on admits of its own; the
/// producer checkpoints exactly that frame, trims to its start once the cloud holds it,
/// and a read from the new floor still rebuilds the file.
#[tokio::test]
async fn a_snapshot_is_checkpointed_then_trimmed_once_the_cloud_holds_it() {
    let rig = rig(StandInDoor::new());
    let path = rig.file_head("s1", "s1.jsonl", 1);
    let container = container_ref("s1");
    append(&path, &["{\"a\":1}", "{\"b\":2}"]);
    let mut driver = rig.driver(pacing(), false);
    driver.settle().await;
    let before = rig.stored("s1").end;
    std::fs::write(&path, b"{\"rewritten\":true}\n").unwrap();
    driver.settle().await;
    let stored = rig.stored("s1");
    let start = before;
    let end = stored.end;
    // The snapshot is one admit: it starts and ends on admit boundaries.
    assert!(rig.door.records(&container).contains(&(start, end)));
    assert_eq!(rig.door.checkpoints(&container), [(start, end)].into());
    // The cloud doesn't hold it yet: the trim waits.
    assert_eq!(rig.door.stream(&container).0, 0);
    assert_eq!(rig.door.calls("session.trim"), 0);
    assert!(stored.retention.is_some());
    rig.door.upload(&container, None);
    driver.settle().await;
    assert_eq!(rig.door.stream(&container).0, start);
    assert_eq!(rig.stored("s1").retention, None);
    assert_eq!(rig.replay("s1").file, b"{\"rewritten\":true}\n");
    // The stream goes on above the floor.
    append(&path, &["{\"c\":3}"]);
    driver.settle().await;
    assert_eq!(rig.replay("s1").file, std::fs::read(&path).unwrap());
}

/// A Stop isn't retried in a loop. Expected ownership changes stop without reporting an error;
/// unexpected stops still name the affected stream on health.
#[tokio::test]
async fn stop_codes_are_never_retried() {
    let stops: Vec<&str> = refusals::STREAM_REFUSALS
        .iter()
        .filter(|row| {
            row.methods.contains(&"session.admit")
                && row.next == refusals::Next::Stop
                && row.code != "offset_mismatch"
        })
        .map(|row| row.code)
        .collect();
    assert!(stops.contains(&"lease_held_elsewhere"));
    assert!(stops.contains(&"cut_pending_handoff"));
    assert!(stops.contains(&"record_too_large"));
    for code in stops {
        let rig = rig(StandInDoor::uploading());
        let path = rig.file_head("s1", "s1.jsonl", 1);
        append(&path, &["{\"a\":1}"]);
        rig.door
            .refuse_next("session.admit", code, serde_json::Value::Null);
        let mut driver = rig.driver(pacing(), false);
        for _ in 0..20 {
            append(&path, &["{\"more\":1}"]);
            driver.round().await;
        }
        assert_eq!(rig.door.calls("session.admit"), 1, "{code} was sent again");
        assert_eq!(
            driver.stopped("s1").map(|(stopped, _)| stopped).as_deref(),
            Some(code)
        );
        assert_eq!(
            rig.stops.lock().unwrap().last().cloned().flatten(),
            (!matches!(code, "cut_pending_handoff" | "container_handed_off"))
                .then(|| format!("agent stream stopped: s1: {code}"))
        );
    }
    for code in ["unavailable", "lease_acquiring", "lease_unavailable"] {
        let rig = rig(StandInDoor::uploading());
        let path = rig.file_head("s1", "s1.jsonl", 1);
        append(&path, &["{\"a\":1}"]);
        rig.door
            .refuse_next("session.admit", code, serde_json::Value::Null);
        let mut driver = rig.driver(pacing(), false);
        // The refused pass ends one settling; the retry comes with the next.
        driver.settle().await;
        driver.settle().await;
        assert_eq!(driver.stopped("s1"), None, "{code}");
        assert_eq!(
            rig.replay("s1").file,
            std::fs::read(&path).unwrap(),
            "{code}"
        );
    }
}

/// Another computer's hold on a stream can end, and then the chat that goes on here has to be
/// backed up again without a restart of the module.
#[tokio::test(start_paused = true)]
async fn a_stream_that_another_computer_held_is_asked_about_again() {
    for (code, first) in [
        (
            "lease_held_elsewhere",
            Some("agent stream stopped: s1: lease_held_elsewhere"),
        ),
        // The usual answer after a move, so health is silent until it comes again.
        ("container_handed_off", None),
    ] {
        let rig = rig(StandInDoor::uploading());
        let path = rig.file_head("s1", "s1.jsonl", 1);
        append(&path, &["{\"a\":1}"]);
        let told = || rig.stops.lock().unwrap().last().cloned().flatten();
        let refuse = || {
            rig.door
                .refuse_next("session.admit", code, serde_json::Value::Null)
        };
        let mut driver = rig.driver(pacing(), false);
        refuse();
        driver.round().await;
        assert_eq!(told().as_deref(), first);
        tokio::time::advance(Duration::from_secs(299)).await;
        driver.settle().await;
        assert_eq!(rig.door.calls("session.admit"), 1, "{code}");

        refuse();
        tokio::time::advance(Duration::from_secs(1)).await;
        driver.settle().await;
        assert_eq!(rig.door.calls("session.admit"), 2, "{code}");
        let named = format!("agent stream stopped: s1: {code}");
        assert_eq!(told(), Some(named));

        tokio::time::advance(Duration::from_secs(300)).await;
        driver.settle().await;
        assert_eq!(told(), None, "{code}");
        assert_eq!(rig.replay("s1").file, std::fs::read(&path).unwrap());
    }
}

#[tokio::test(start_paused = true)]
async fn a_chat_that_moved_away_is_not_asked_about_again() {
    let rig = rig(StandInDoor::uploading());
    let path = rig.file_head("s1", "s1.jsonl", 1);
    append(&path, &["{\"a\":1}"]);
    rig.door.refuse_next(
        "session.admit",
        "container_handed_off",
        serde_json::Value::Null,
    );
    let mut driver = rig.driver(pacing(), false);
    driver.round().await;
    rig.store
        .with_conn(|conn| {
            conn.execute_batch(
                "PRAGMA foreign_keys=OFF;
                 INSERT INTO runner_move_freeze VALUES ('s1', 'cut', 's1', 's1');",
            )
        })
        .unwrap();
    tokio::time::advance(Duration::from_secs(3_600)).await;
    driver.settle().await;
    assert_eq!(rig.door.calls("session.admit"), 1);
    assert_eq!(rig.stops.lock().unwrap().last().cloned().flatten(), None);
}

/// Engram is there and takes nothing of a chat, so what is written meanwhile isn't backed up.
#[tokio::test(start_paused = true)]
async fn a_backup_that_waits_for_over_an_hour_is_told_until_it_goes_on() {
    let rig = rig(StandInDoor::uploading());
    let path = rig.file_head("s1", "s1.jsonl", 1);
    append(&path, &["{\"a\":1}"]);
    let told = || rig.stops.lock().unwrap().last().cloned().flatten();
    let mut driver = rig.driver(pacing(), false);
    for (minutes, health) in [
        (0, None),
        (59, None),
        (
            2,
            Some("not backed up for over an hour: s1: lease_acquiring"),
        ),
    ] {
        tokio::time::advance(std::time::Duration::from_secs(minutes * 60)).await;
        rig.door
            .refuse_next("session.admit", "lease_acquiring", serde_json::Value::Null);
        driver.round().await;
        assert_eq!(told().as_deref(), health, "{minutes}");
    }
    tokio::time::advance(std::time::Duration::from_secs(120)).await;
    driver.settle().await;
    driver.settle().await;
    assert_eq!(told(), None);
    assert_eq!(rig.replay("s1").file, std::fs::read(&path).unwrap());
}

#[tokio::test(start_paused = true)]
async fn an_unreachable_door_backs_off_and_logs_once() {
    use serde_json::Value;
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct ObservedDoor(live::SubcDoor, AtomicUsize);
    #[async_trait::async_trait]
    impl Transport for ObservedDoor {
        async fn call(&self, method: &str, params: Value) -> Result<Value, DoorError> {
            self.1.fetch_add(1, Ordering::SeqCst);
            self.0.call(method, params).await
        }
    }

    const OUTAGE: &str = "session-door unavailable; retrying in the background";
    let (lines, _capture) = crate::logging::tests::Lines::of(&[
        OUTAGE,
        "session-door call failed",
        "stream paused; retrying later",
        "stream stopped",
    ]);
    let rig = rig(StandInDoor::uploading());
    let path = rig.file_head("s1", "s1.jsonl", 1);
    append(&path, &["{\"a\":1}"]);
    let door = Arc::new(ObservedDoor(
        live::SubcDoor::attested_for_test(rig.dir.path().join("missing-connection.json")),
        AtomicUsize::new(0),
    ));
    let mut driver = rig.driver_with(door.clone(), Pacing::default(), false);

    driver.round().await;
    assert_eq!(door.1.load(Ordering::SeqCst), 1);
    for (delay, attempts) in [(1, 2), (2, 3), (4, 4)] {
        tokio::time::advance(Duration::from_millis(delay * 1000 - 1)).await;
        driver.round().await;
        assert_eq!(door.1.load(Ordering::SeqCst), attempts - 1);
        tokio::time::advance(Duration::from_millis(1)).await;
        driver.round().await;
        assert_eq!(door.1.load(Ordering::SeqCst), attempts);
    }
    assert_eq!(driver.stopped("s1"), None);
    let logs = lines.taken();
    assert_eq!(
        logs.iter()
            .map(|line| line.message.as_str())
            .collect::<Vec<_>>(),
        [OUTAGE]
    );
}

#[tokio::test(start_paused = true)]
async fn a_restored_stream_retries_verification_before_admitting() {
    let rig = rig(StandInDoor::uploading());
    let path = rig.file_head("s1", "s1.jsonl", 1);
    append(&path, &["{\"a\":1}"]);
    rig.driver(pacing(), false).settle().await;
    append(&path, &["{\"b\":2}"]);
    let admits = rig.door.calls("session.admit");
    let checks = rig.door.calls("session.digest");
    rig.door
        .refuse_next("session.digest", "unavailable", serde_json::Value::Null);
    let mut driver = rig.driver(Pacing::default(), true);

    driver.round().await;
    assert_eq!(rig.door.calls("session.digest"), checks + 1);
    assert_eq!(
        rig.door.calls("session.admit"),
        admits,
        "admitted in the round that failed verification"
    );
    tokio::time::advance(Duration::from_millis(999)).await;
    driver.round().await;
    assert_eq!(rig.door.calls("session.digest"), checks + 1);
    assert_eq!(rig.door.calls("session.admit"), admits);
    tokio::time::advance(Duration::from_millis(1)).await;
    driver.settle().await;
    assert_eq!(
        rig.door.calls("session.digest"),
        checks + 2,
        "never retried verification"
    );
    assert_eq!(rig.door.calls("session.admit"), admits + 1);
    assert_eq!(rig.replay("s1").file, std::fs::read(&path).unwrap());
}

/// Our store restored to an older copy: the cursor is behind Engram. The producer checks
/// it against Engram's offsets and digest, reads the stream back and verifies it, and
/// stands at Engram's end; the next pass sends only what the file holds beyond it.
#[tokio::test]
async fn a_restored_store_reads_the_stream_back_before_admitting() {
    let rig = rig(StandInDoor::uploading());
    let path = rig.file_head("s1", "s1.jsonl", 1);
    let container = container_ref("s1");
    append(&path, &["{\"a\":1}"]);
    let mut driver = rig.driver(pacing(), false);
    driver.settle().await;
    let old = rig.stored("s1");
    append(&path, &["{\"b\":2}", "{\"c\":3}"]);
    driver.settle().await;
    let engram_end = rig.door.stream(&container).1.len() as u64;
    drop(driver);
    // Put the older cursor back, as a restored store holds it.
    cursor::Cursors::open(rig.store.clone())
        .unwrap()
        .rewound(&old)
        .unwrap();
    append(&path, &["{\"d\":4}"]);
    let admits = rig.door.calls("session.admit");
    let mut driver = rig.driver(pacing(), true);
    driver.settle().await;
    assert_eq!(driver.stopped("s1"), None);
    assert!(rig.door.calls("session.read") > 0);
    assert_eq!(rig.replay("s1").file, std::fs::read(&path).unwrap());
    // Only the new line went out after the read.
    assert_eq!(rig.door.calls("session.admit"), admits + 1);
    assert!(rig.stored("s1").end > engram_end);
}

enum ReadFault {
    None,
    BadDigest,
    TimeoutSecondPage,
    HoldPage,
}

struct ReadProbe {
    door: Arc<StandInDoor>,
    fault: ReadFault,
    reads: Mutex<Vec<(u64, u64)>>,
    started: tokio::sync::Notify,
    allow_healthy_check: tokio::sync::Notify,
    healthy_verified: std::sync::atomic::AtomicBool,
    release: tokio::sync::Notify,
    healthy_admitted: tokio::sync::Notify,
}

impl ReadProbe {
    fn new(rig: &Rig, fault: ReadFault) -> Arc<Self> {
        Arc::new(Self {
            door: rig.door.clone(),
            fault,
            reads: Mutex::default(),
            started: Default::default(),
            allow_healthy_check: Default::default(),
            healthy_verified: false.into(),
            release: Default::default(),
            healthy_admitted: Default::default(),
        })
    }
}

#[async_trait::async_trait]
impl Transport for ReadProbe {
    async fn call(&self, method: &str, params: Value) -> Result<Value, DoorError> {
        if method == "session.read" {
            let count = {
                let mut reads = self.reads.lock().unwrap();
                reads.push((
                    params["fromOffset"].as_u64().unwrap(),
                    params["limit"].as_u64().unwrap(),
                ));
                reads.len()
            };
            match self.fault {
                ReadFault::TimeoutSecondPage if count == 2 => {
                    tokio::time::timeout(Duration::from_millis(1), std::future::pending::<()>())
                        .await
                        .unwrap_err();
                    return Err(DoorError::new("unavailable", "read page deadline elapsed"));
                }
                ReadFault::HoldPage if count == 1 => {
                    self.started.notify_one();
                    self.allow_healthy_check.notify_one();
                    self.release.notified().await;
                }
                _ => {}
            }
        }
        use std::sync::atomic::Ordering;
        let healthy = matches!(self.fault, ReadFault::HoldPage)
            && params["sessionRef"] == container_ref("healthy");
        if healthy && method == "session.digest" {
            self.allow_healthy_check.notified().await;
            self.healthy_verified.store(true, Ordering::Relaxed);
        }
        let mut reply = self.door.call(method, params).await?;
        if method == "session.digest" && matches!(self.fault, ReadFault::BadDigest) {
            reply["digest"] = Value::String("0".repeat(64));
        }
        if healthy && method == "session.admit" {
            assert!(self.healthy_verified.load(Ordering::Relaxed));
            self.healthy_admitted.notify_one();
        }
        Ok(reply)
    }
}

/// A multi-page file stream with a few small frames Engram admitted but our cursor didn't record.
async fn file_stream_ahead() -> (Rig, std::path::PathBuf, cursor::Cursor, u64) {
    let rig = rig(StandInDoor::uploading());
    let path = rig.file_head("repair", "repair.jsonl", 1);
    let line = format!(r#"{{"text":"{}"}}"#, "x".repeat(2 * door::PAYLOAD_CAP));
    append(&path, &[&line]);
    rig.driver(pacing(), false).settle().await;
    let before = rig.stored("repair");
    assert!(before.end > 2 * door::PAYLOAD_CAP as u64);
    assert!(before.partial.is_none());
    let eng = Door::new(rig.door.clone());
    let mut end = before.end;
    for line in [r#"{"next":1}"#, r#"{"next":2}"#, r#"{"next":3}"#] {
        append(&path, &[line]);
        let bytes = frame::encode(Kind::FileAppend, format!("{line}\n").as_bytes());
        end = eng
            .admit(&before.container, end, &bytes)
            .await
            .unwrap()
            .durable_offset;
    }
    (rig, path, before, end)
}

#[tokio::test]
async fn recovery_reads_only_the_gap_past_a_saved_cursor() {
    let (rig, path, before, end) = file_stream_ahead().await;
    append(&path, &[r#"{"next":4}"#]);
    let probe = ReadProbe::new(&rig, ReadFault::None);
    let admits = rig.door.calls("session.admit");
    // Not marked as restored: the first new admit discovers the mismatch.
    let mut driver = rig.driver_with(probe.clone(), pacing(), false);
    driver.settle().await;
    assert_eq!(driver.stopped("repair"), None);
    assert_eq!(
        *probe.reads.lock().unwrap(),
        [(before.end, end - before.end)]
    );
    // One rejected admit at the old end, then the new line at the verified end.
    assert_eq!(rig.door.calls("session.admit"), admits + 2);
    assert_eq!(rig.door.records(&before.container).last().unwrap().0, end);
    assert_eq!(rig.replay("repair").file, std::fs::read(path).unwrap());
}

#[tokio::test]
async fn recovery_digest_mismatch_stops_without_saving_or_admitting() {
    let (rig, _path, before, _) = file_stream_ahead().await;
    let probe = ReadProbe::new(&rig, ReadFault::BadDigest);
    let admits = rig.door.calls("session.admit");
    let mut driver = rig.driver_with(probe, pacing(), true);
    driver.settle().await;
    assert_eq!(
        driver.stopped("repair").unwrap().0,
        "agent_stream_read_digest_mismatch"
    );
    assert_eq!(rig.stored("repair"), before);
    assert_eq!(rig.door.calls("session.admit"), admits);
}

#[tokio::test(start_paused = true)]
async fn full_recovery_resumes_a_split_frame_after_a_page_timeout() {
    let (rig, path, mut before, end) = file_stream_ahead().await;
    before.hash.clear();
    cursor::Cursors::open(rig.store.clone())
        .unwrap()
        .rewound(&before)
        .unwrap();
    let probe = ReadProbe::new(&rig, ReadFault::TimeoutSecondPage);
    let admits = rig.door.calls("session.admit");
    let mut driver = rig.driver_with(probe.clone(), pacing(), true);
    driver.round().await;
    assert_eq!(
        rig.stored("repair"),
        before,
        "a page does not commit an unverified cursor"
    );
    driver.settle().await;
    let cap = door::PAYLOAD_CAP as u64;
    assert_eq!(
        *probe.reads.lock().unwrap(),
        [(0, cap), (cap, cap), (cap, cap), (2 * cap, end - 2 * cap)]
    );
    assert_eq!(driver.stopped("repair"), None);
    assert_eq!(rig.stored("repair").end, end);
    assert_eq!(rig.door.calls("session.admit"), admits);
    assert_eq!(rig.replay("repair").file, std::fs::read(path).unwrap());
}

#[tokio::test]
async fn a_held_recovery_read_does_not_block_another_streams_admit() {
    let (rig, _, before, end) = file_stream_ahead().await;
    // Cover the healthy stream without starting recovery of the other head yet.
    let repair_head = rig.heads.0.lock().unwrap().pop().unwrap();
    let healthy = rig.file_head("healthy", "healthy.jsonl", 2);
    append(&healthy, &[r#"{"already_covered":true}"#]);
    rig.driver(pacing(), false).settle().await;
    rig.heads.0.lock().unwrap().push(repair_head);
    append(&healthy, &[r#"{"unrelated":true}"#]);
    let probe = ReadProbe::new(&rig, ReadFault::HoldPage);
    let _producer =
        producer::spawn(rig.parts(probe.clone(), pacing(), true, ContainerNaming::Legacy)).unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        probe.started.notified().await;
        probe.healthy_admitted.notified().await;
    })
    .await
    .expect("the healthy cursor could not verify and admit while the read was held");
    assert_eq!(rig.stored("repair"), before);
    assert_eq!(rig.replay("healthy").file, std::fs::read(healthy).unwrap());
    probe.release.notify_one();
    tokio::time::timeout(Duration::from_secs(5), async {
        while rig.stored("repair").end != end {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("recovery did not finish after releasing the read");
}

/// The restore lists what it would rebuild before doing anything, rebuilds a missing
/// session file byte for byte from its stream, and leaves present data alone.
#[tokio::test]
async fn restore_rebuilds_a_missing_file_and_leaves_present_data_alone() {
    let rig = rig(StandInDoor::uploading());
    let gone = rig.file_head("gone", "gone.jsonl", 2);
    let kept = rig.file_head("kept", "kept.jsonl", 1);
    append(&gone, &["{\"a\":1}", "{\"b\":2}"]);
    append(&kept, &["{\"k\":1}"]);
    let mut driver = rig.driver(pacing(), false);
    driver.settle().await;
    let original = std::fs::read(&gone).unwrap();
    std::fs::remove_file(&gone).unwrap();
    struct Known(Vec<Head>);
    impl restore::RestoreHeads for Known {
        fn head(&self, session_ref: &str) -> Option<Head> {
            self.0
                .iter()
                .find(|head| head.session_ref == session_ref)
                .cloned()
        }
    }
    let restorer = Restorer {
        door: Door::new(rig.door.clone() as Arc<dyn door::Transport>),
        cursors: Arc::new(cursor::Cursors::open(rig.store.clone()).unwrap()),
        move_cursors: None,
        heads: Arc::new(Known(rig.heads.0.lock().unwrap().clone())),
        journals: None,
        opencode2: None,
        residence: Default::default(),
    };
    let plan = restorer
        .run(RestoreRequest {
            dry_run: true,
            sessions: None,
        })
        .await
        .unwrap();
    let actions: Vec<(String, String)> = plan["sessions"]
        .as_array()
        .unwrap()
        .iter()
        .map(|entry| {
            (
                entry["session_ref"].as_str().unwrap().into(),
                entry["action"].as_str().unwrap().into(),
            )
        })
        .collect();
    assert_eq!(
        actions,
        [
            ("gone".to_string(), "rebuild".to_string()),
            ("kept".to_string(), "present".to_string())
        ]
    );
    assert!(!gone.exists(), "a dry run writes nothing");
    let done = restorer
        .run(RestoreRequest {
            dry_run: false,
            sessions: Some(vec!["gone".into(), "nobody".into()]),
        })
        .await
        .unwrap();
    assert_eq!(std::fs::read(&gone).unwrap(), original);
    let sessions = done["sessions"].as_array().unwrap();
    assert!(sessions
        .iter()
        .any(|entry| entry["session_ref"] == "gone" && entry["action"] == "rebuilt"));
    assert!(sessions.iter().any(|entry| entry["session_ref"] == "nobody"
        && entry["refused"]["code"] == "agent_stream_unknown_session"));
}

/// Only an unscoped direct caller, the operator, may run the restore.
#[tokio::test]
async fn only_the_operator_may_restore() {
    let body = br#"{"method":"agent_streams.restore","params":{"dry_run":true}}"#;
    assert!(is_restore(body));
    assert!(!is_restore(br#"{"method":"events_get"}"#));
    let module = subc_protocol::Principal::Reserved {
        module_id: "prefrontal-core".into(),
    };
    for (principal, scoped) in [
        (Some(&module), false),
        (None, false),
        (Some(&subc_protocol::Principal::Direct), true),
    ] {
        assert_eq!(
            serve_restore(None, principal, scoped, body)
                .await
                .unwrap_err()
                .0,
            "caller_forbidden"
        );
    }
    assert_eq!(
        serve_restore(None, Some(&subc_protocol::Principal::Direct), false, body)
            .await
            .unwrap_err()
            .0,
        "unavailable"
    );
}

const OPENCODE2_SCHEMA: &str = "
    CREATE TABLE `session_message` (`id` text PRIMARY KEY, `session_id` text NOT NULL,
        `type` text NOT NULL, `seq` integer NOT NULL, `time_created` integer NOT NULL,
        `time_updated` integer NOT NULL, `data` text NOT NULL);
    CREATE TABLE `session_part` (`message_id` text NOT NULL, `session_id` text NOT NULL,
        `ordinal` integer NOT NULL, `type` text NOT NULL, `call_id` text,
        `time_created` integer NOT NULL, `time_updated` integer NOT NULL,
        `data` text NOT NULL, CONSTRAINT `session_part_pk` PRIMARY KEY(`message_id`, `ordinal`));
    CREATE TABLE `blob_ref` (`session_id` text NOT NULL, `message_id` text NOT NULL,
        `hash` text NOT NULL, `seq` integer NOT NULL,
        CONSTRAINT `blob_ref_pk` PRIMARY KEY(`session_id`, `message_id`, `hash`));
    CREATE TABLE `blob` (`hash` text PRIMARY KEY, `mime` text NOT NULL, `bytes` integer NOT NULL,
        `width` integer, `height` integer, `data` blob NOT NULL, `time_created` integer NOT NULL);
    CREATE UNIQUE INDEX `session_message_session_seq_idx` ON `session_message` (`session_id`,`seq`);";

struct Database(rusqlite::Connection);

impl Database {
    fn put(&self, id: &str, kind: &str, seq: i64, updated: i64, data: &str) {
        self.0
            .execute(
                "INSERT INTO session_message VALUES (?1,'ses_1',?2,?3,1,?4,?5)
                 ON CONFLICT(id) DO UPDATE SET time_updated = ?4, data = ?5",
                rusqlite::params![id, kind, seq, updated, data],
            )
            .unwrap();
    }

    /// Every message as the stream should hold it, in `seq` order, up to the first
    /// unfinished reply.
    fn expected(&self) -> Vec<(String, Vec<u8>)> {
        let mut statement = self
            .0
            .prepare("SELECT id, type, data FROM session_message ORDER BY seq")
            .unwrap();
        let rows: Vec<(String, String, String)> = statement
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        rows.into_iter()
            .take_while(|(_, kind, data)| kind != "assistant" || data.contains("completed"))
            .map(|(id, kind, data)| {
                let payload = records::record(&id, &kind, &data);
                (id, payload)
            })
            .collect()
    }
}

fn record_rig() -> (Rig, Database) {
    record_rig_with(StandInDoor::uploading(), "oc")
}

fn record_rig_with(door: StandInDoor, session_ref: &str) -> (Rig, Database) {
    let rig = rig(door);
    let database = rig.dir.path().join("opencode.db");
    let db = rusqlite::Connection::open(&database).unwrap();
    db.execute_batch(OPENCODE2_SCHEMA).unwrap();
    rig.heads.0.lock().unwrap().push(Head {
        session_ref: session_ref.into(),
        harness: "opencode2".into(),
        native: "ses_1".into(),
        source: Source::Records {
            database,
            native: "ses_1".into(),
            server: rig.dir.path().display().to_string(),
        },
        project_root: rig.dir.path().display().to_string(),
        last_activity: 1,
    });
    (rig, Database(db))
}

/// An OpenCode 2 session streams its info and each finished message as OpenCode's public
/// shape, holds back an unfinished reply, sends an edited message again and a removal
/// once the session's run ends, and its stream replays to the session's rows.
#[tokio::test]
async fn a_record_stream_follows_puts_edits_and_removals() {
    let (rig, db) = record_rig();
    let user = r#"{"time":{"created":1},"text":"hello"}"#;
    let done = |text: &str| format!(r#"{{"time":{{"created":2,"completed":3}},"text":"{text}"}}"#);
    db.put("msg_1", "user", 1, 10, user);
    db.put("msg_2", "assistant", 2, 11, &done("hi"));
    db.put("msg_3", "user", 3, 12, user);
    db.put("msg_4", "assistant", 4, 13, r#"{"time":{"created":4}}"#);
    let mut driver = rig.driver(pacing(), false);
    driver.settle().await;
    let replay = rig.replay("oc");
    assert_eq!(replay.records, db.expected());
    assert_eq!(replay.records.len(), 3, "the unfinished reply waits");
    assert_eq!(
        replay.info.as_deref(),
        Some(&br#"{"id":"ses_1","title":"t"}"#[..])
    );
    assert_eq!(replay.header.unwrap()["harness"], "opencode2");

    // The reply finishes; an earlier message is edited.
    db.put("msg_4", "assistant", 4, 20, &done("there"));
    db.put("msg_2", "assistant", 2, 21, &done("hi, edited"));
    note(&rig.store, "oc", Change::Finished);
    driver.settle().await;
    assert_eq!(rig.replay("oc").records, db.expected());

    // An undo removes the newest turn. The host reports it, and the ids are compared.
    db.0.execute("DELETE FROM session_message WHERE seq >= 3", [])
        .unwrap();
    note(&rig.store, "oc", Change::Removed);
    driver.settle().await;
    assert_eq!(rig.replay("oc").records, db.expected());
    assert_eq!(rig.replay("oc").records.len(), 2);
    let ids = cursor::Cursors::open(rig.store.clone())
        .unwrap()
        .ids("oc")
        .unwrap();
    assert_eq!(ids, ["msg_1".to_string(), "msg_2".to_string()].into());
}

/// A run's end compares the rows of that run with the stream, and no older ones. All rows
/// and ids are compared once a day, also what changed in a run before the last.
#[tokio::test]
async fn a_runs_end_checks_that_runs_rows_and_a_day_later_all_are() {
    // Twice as many as every pass looks back at.
    const RUN: i64 = 128;
    let (rig, db) = record_rig();
    let message = |text: &str| format!(r#"{{"time":{{"created":1}},"text":"{text}"}}"#);
    let edit = |seq: i64| {
        let id = format!("msg_{seq}");
        db.put(&id, "user", seq, 1000 + seq, &message("edited"));
    };
    let edited = || -> Vec<String> {
        let records = rig.replay("oc").records.into_iter();
        records
            .filter(|(_, payload)| String::from_utf8_lossy(payload).contains("edited"))
            .map(|(id, _)| id)
            .collect()
    };
    let mut driver = rig.driver(pacing(), false);
    for run in 0..3 {
        for seq in run * RUN + 1..=(run + 1) * RUN {
            db.put(&format!("msg_{seq}"), "user", seq, seq, &message("first"));
        }
        note(&rig.store, "oc", Change::Finished);
        driver.settle().await;
        if run == 2 {
            edit(1);
            edit(2 * RUN + 1);
            db.0.execute("DELETE FROM session_message WHERE id = 'msg_2'", [])
                .unwrap();
        }
        note(&rig.store, "oc", Change::RunEnded);
        driver.settle().await;
    }
    assert_eq!(edited(), ["msg_257"], "only the ended run's rows are read");
    assert_eq!(rig.replay("oc").records.len(), 3 * RUN as usize);

    tokio::time::pause();
    tokio::time::advance(Pacing::default().compare_all).await;
    tokio::time::resume();
    note(&rig.store, "oc", Change::RunEnded);
    driver.settle().await;
    assert_eq!(edited(), ["msg_1", "msg_257"]);
    assert_eq!(rig.replay("oc").records, db.expected());
}

#[tokio::test]
async fn forward_recovery_updates_the_index_without_losing_earlier_records() {
    let (rig, db) = record_rig();
    let old = r#"{"time":{"created":1},"text":"original"}"#;
    let new = r#"{"time":{"created":1},"text":"edited"}"#;
    for (id, seq) in [("kept", 1), ("edited", 2), ("removed", 3)] {
        db.put(id, "user", seq, seq, old);
    }
    rig.driver(pacing(), false).settle().await;
    let before = rig.stored("oc");
    db.put("edited", "user", 2, 4, new);
    db.0.execute("DELETE FROM session_message WHERE id = 'removed'", [])
        .unwrap();
    let edited = records::record("edited", "user", new);
    let eng = Door::new(rig.door.clone());
    let gap: Vec<_> = [
        frame::encode(Kind::RecordPut, &edited),
        frame::encode(Kind::RecordRemove, br#"{"ids":["removed"]}"#),
    ]
    .concat();
    let end = eng
        .admit(&before.container, before.end, &gap)
        .await
        .unwrap()
        .durable_offset;
    let probe = ReadProbe::new(&rig, ReadFault::None);
    let admits = rig.door.calls("session.admit");
    let mut driver = rig.driver_with(probe.clone(), pacing(), true);
    driver.settle().await;
    assert_eq!(driver.stopped("oc"), None);
    assert_eq!(
        *probe.reads.lock().unwrap(),
        [(before.end, end - before.end)]
    );
    assert_eq!(rig.stored("oc").end, end);
    assert_eq!(rig.door.calls("session.admit"), admits);
    let puts = driver.cursors().active_puts("oc").unwrap();
    let expected = db.expected();
    assert_eq!(puts.len(), expected.len());
    for (id, payload) in expected {
        assert_eq!(puts[&id].bytes, payload.len() as u64);
        assert_eq!(puts[&id].digest, hash::digest_hex(&payload));
    }
}

#[tokio::test]
async fn a_restored_stream_can_resume_before_its_replacement_is_admitted() {
    let rig = rig(StandInDoor::uploading());
    let path = rig.file_head(MOVE_HEAD, "pi.jsonl", 1);
    std::fs::write(path, b"native history\n").unwrap();
    let driver = |restored| {
        rig.driver_with_naming(
            rig.door.clone(),
            pacing(),
            restored,
            ContainerNaming::SessionRef,
        )
    };
    driver(false).settle().await;
    let cut = "00000000000000000000000000000001";
    rig.store
        .with_conn_fenced(|tx| {
            tx.execute(
                "INSERT INTO runner_move_cut VALUES (?1,'[]','released')",
                [cut],
            )?;
            tx.execute(
                "INSERT INTO runner_move_freeze VALUES (?1,?2,'ses_1','ses_1')",
                [MOVE_HEAD, cut],
            )?;
            Ok(())
        })
        .unwrap();

    let mut producer = driver(true);
    assert!(!producer.round().await, "the restored stream is suspended");
    assert!(
        producer.cursor(MOVE_HEAD).is_some(),
        "the sweep loaded its cursor"
    );

    // The old head is gone and the freeze is lifted, but the imported head is not admitted yet.
    rig.heads.0.lock().unwrap().clear();
    rig.store
        .with_conn_fenced(|tx| {
            tx.execute(
                "DELETE FROM runner_move_freeze WHERE session_ref=?1",
                [MOVE_HEAD],
            )?;
            Ok(())
        })
        .unwrap();
    assert!(!producer.round().await);
    assert!(producer.cursor(MOVE_HEAD).is_none());
}

#[tokio::test]
async fn a_returning_record_stream_uses_the_replaced_index_on_its_first_pass() {
    use std::sync::atomic::Ordering;

    let (rig, db) = record_rig_with(StandInDoor::uploading(), MOVE_HEAD);
    let driver = || {
        rig.driver_with_naming(
            rig.door.clone(),
            pacing(),
            false,
            ContainerNaming::SessionRef,
        )
    };
    let cut = "00000000000000000000000000000001";
    db.put(
        "msg_1",
        "user",
        1,
        10,
        r#"{"time":{"created":1},"text":"source"}"#,
    );
    driver().settle().await;
    let old_len = db.expected()[0].1.len() as u64;
    rig.store
        .with_conn_fenced(|tx| {
            tx.execute(
                "INSERT INTO runner_move_cut VALUES (?1,'[]','released')",
                [cut],
            )?;
            tx.execute(
                "INSERT INTO runner_move_freeze VALUES (?1,?2,'ses_1','ses_1')",
                [MOVE_HEAD, cut],
            )?;
            Ok(())
        })
        .unwrap();

    let mut producer = driver();
    // Prime the total the producer would have cached before releasing the chat.
    assert_eq!(
        producer.cursors().message_bytes(MOVE_HEAD).unwrap(),
        old_len
    );
    assert!(!producer.round().await, "the released stream is suspended");

    db.put(
        "msg_1",
        "user",
        1,
        11,
        r#"{"time":{"created":1},"text":"a longer edit on the other computer"}"#,
    );
    let messages = db.expected();
    let (id, body) = &messages[0];
    let new_len = body.len() as u64;
    assert!(new_len > old_len);
    // Model the activation commit: it can replace the record index and remove
    // the outgoing freeze in one transaction.
    rig.store.with_conn_fenced(|tx| {
        tx.execute("DELETE FROM harness_runner_move_stream_id WHERE session_ref=?1", [MOVE_HEAD])?;
        tx.execute("INSERT INTO harness_runner_move_stream_id (session_ref,record_id,bytes,digest,put_at)
            VALUES (?1,?2,?3,?4,(SELECT stream_end FROM harness_runner_move_stream WHERE session_ref=?1))",
            rusqlite::params![MOVE_HEAD, id, new_len as i64, hash::digest_hex(body)])?;
        tx.execute("DELETE FROM runner_move_freeze WHERE session_ref=?1", [MOVE_HEAD])?;
        Ok(())
    }).unwrap();

    producer.round().await;
    let cursors = producer.cursors();
    assert_eq!(
        cursors.byte_total_scans.load(Ordering::Relaxed),
        2,
        "the first pass after activation must read the new index"
    );
    assert_eq!(cursors.message_bytes(MOVE_HEAD).unwrap(), new_len);
}

/// A record stream that grew past twice its message bytes is rewritten as one
/// `record_snapshot`, checkpointed and trimmed to; a read from the floor still rebuilds
/// the session.
#[tokio::test]
async fn a_record_stream_grown_past_twice_its_messages_is_snapshotted() {
    let (rig, db) = record_rig();
    let mut driver = rig.driver(pacing(), false);
    db.put(
        "msg_1",
        "user",
        1,
        10,
        r#"{"time":{"created":1},"text":"a"}"#,
    );
    driver.settle().await;
    for edit in 0..10 {
        db.put(
            "msg_1",
            "user",
            1,
            11 + edit,
            &format!(r#"{{"time":{{"created":1}},"text":"edit {edit}"}}"#),
        );
        note(&rig.store, "oc", Change::RunEnded);
        driver.settle().await;
    }
    let container = container_ref("oc");
    let floor = rig.door.stream(&container).0;
    assert!(floor > 0, "the stream was trimmed to a snapshot");
    assert_eq!(rig.door.checkpoints(&container).keys().last(), Some(&floor));
    let replay = rig.replay("oc");
    assert!(replay.header.is_none(), "the header was trimmed away");
    assert_eq!(replay.records, db.expected());
    // Once snapshotted, the stream doesn't snapshot again until its own edits grow it.
    let snapshots = rig.door.checkpoints(&container).len();
    note(&rig.store, "oc", Change::RunEnded);
    driver.settle().await;
    assert_eq!(rig.door.checkpoints(&container).len(), snapshots);
    assert!(matches!(
        rig.stored("oc").position,
        Position::Records { .. }
    ));
}

/// A message OpenCode keeps partly in `session_part` rows stops its stream by name rather
/// than stream a record its restore would get wrong.
#[tokio::test]
async fn a_message_with_parts_stops_its_stream_by_name() {
    let (rig, db) = record_rig();
    db.put("msg_1", "user", 1, 10, r#"{"time":{"created":1}}"#);
    db.0.execute(
        "INSERT INTO session_part VALUES ('msg_1','ses_1',0,'text',NULL,1,1,'{}')",
        [],
    )
    .unwrap();
    let mut driver = rig.driver(pacing(), false);
    driver.settle().await;
    assert_eq!(
        driver.stopped("oc").map(|(code, _)| code).as_deref(),
        Some("agent_stream_record_parts")
    );
}

#[tokio::test]
async fn a_file_append_resumes_after_restart_even_if_more_lines_arrive() {
    struct Interrupt {
        door: Arc<StandInDoor>,
        refuse_at: u64,
    }
    #[async_trait::async_trait]
    impl Transport for Interrupt {
        async fn call(&self, method: &str, params: Value) -> Result<Value, DoorError> {
            if method == "session.admit" && params["fromOffset"].as_u64() == Some(self.refuse_at) {
                return Err(DoorError::new("unavailable", "injected interrupted admit"));
            }
            self.door.call(method, params).await
        }
    }

    let rig = rig(StandInDoor::uploading());
    let session = "partial-append";
    let path = rig.file_head(session, "partial.jsonl", 1);
    append(&path, &[r#"{"first":true}"#]);
    rig.driver(pacing(), false).settle().await;
    let before = rig.stored(session);
    let refuse_at = before.end + door::PAYLOAD_CAP as u64;
    let line = format!("{{\"payload\":\"{}\"}}", "a".repeat(door::PAYLOAD_CAP));
    append(&path, &[&line, r#"{"last_in_frame":true}"#]);
    let interrupt = Arc::new(Interrupt {
        door: rig.door.clone(),
        refuse_at,
    });
    let mut interrupted = rig.driver_with(interrupt, pacing(), false);
    interrupted.round().await;
    let partial = rig.stored(session);
    assert_eq!(partial.end, refuse_at);
    assert_eq!(partial.position, before.position);
    assert!(
        partial.partial.is_some(),
        "the admitted prefix must be on disk"
    );
    drop(interrupted);

    append(&path, &[r#"{"after_restart":true}"#]);
    let mut restarted = rig.driver(pacing(), false);
    restarted.settle().await;
    assert_eq!(restarted.stopped(session), None);
    assert!(rig.stored(session).partial.is_none());
    assert!(rig.replay(session).file == std::fs::read(&path).unwrap());
}

#[tokio::test]
async fn replacement_snapshot_recovers_an_acknowledged_chunk_whose_cursor_write_failed() {
    check_replacement_after_lost_cursor(AfterLostCursor::Continue).await;
}

#[tokio::test]
async fn replacement_snapshot_recovers_an_acknowledged_chunk_after_restart_at_zero() {
    check_replacement_after_lost_cursor(AfterLostCursor::Restart).await;
}

#[tokio::test]
async fn replacement_snapshot_refuses_when_the_partly_admitted_bytes_no_longer_match() {
    check_replacement_after_lost_cursor(AfterLostCursor::Rewrite).await;
}

enum AfterLostCursor {
    Continue,
    Restart,
    Rewrite,
}

async fn check_replacement_after_lost_cursor(after: AfterLostCursor) {
    struct DropCursorAtAck {
        door: Arc<StandInDoor>,
        store: Arc<cortexkit_store::SqliteStore>,
        enabled: std::sync::atomic::AtomicBool,
    }

    #[async_trait::async_trait]
    impl Transport for DropCursorAtAck {
        async fn call(&self, method: &str, params: Value) -> Result<Value, DoorError> {
            let drop_cursor = method == "session.admit"
                && params["sessionRef"] == MOVE_HEAD
                && params["bytes"].as_str().unwrap().len() == 2 * door::PAYLOAD_CAP;
            let ack = self.door.call(method, params).await?;
            if drop_cursor
                && self
                    .enabled
                    .swap(false, std::sync::atomic::Ordering::SeqCst)
            {
                // Older resets could erase the cursor row while the writer still held
                // it in memory. Commit the bytes, but make recording the new end fail.
                self.store
                    .with_conn_fenced(|tx| {
                        tx.execute(
                            "DELETE FROM harness_runner_move_stream WHERE session_ref = ?1",
                            [MOVE_HEAD],
                        )
                    })
                    .unwrap();
            }
            Ok(ack)
        }
    }

    let rig = rig(StandInDoor::uploading());
    let old = rig.file_head(MOVE_HEAD, "old.jsonl", 1);
    append(&old, &[r#"{"message":"superseded"}"#]);
    let fault = Arc::new(DropCursorAtAck {
        door: rig.door.clone(),
        store: rig.store.clone(),
        enabled: false.into(),
    });
    let open =
        |transport| rig.driver_with_naming(transport, pacing(), false, ContainerNaming::SessionRef);
    let mut driver = open(fault.clone());
    driver.settle().await;
    let before = driver.cursors().load(MOVE_HEAD).unwrap().unwrap();
    assert_eq!(before.first_fill_end, Some(before.end));

    std::fs::rename(&old, rig.dir.path().join("archived.jsonl")).unwrap();
    rig.heads.0.lock().unwrap().clear();
    let new = rig.file_head(MOVE_HEAD, "replacement.jsonl", 2);
    let line = format!("{{\"message\":\"{}\"}}", "n".repeat(door::PAYLOAD_CAP));
    append(&new, &[&line, r#"{"replacement_tail":true}"#]);
    let snapshot = frame::encode(Kind::FileSnapshot, &std::fs::read(&new).unwrap());
    fault
        .enabled
        .store(true, std::sync::atomic::Ordering::SeqCst);
    driver.round().await;
    assert!(driver.cursors().load(MOVE_HEAD).unwrap().is_none());
    assert_eq!(driver.cursor(MOVE_HEAD).unwrap().end, before.end);
    let durable = before.end + door::PAYLOAD_CAP as u64;
    assert_eq!(
        rig.door.records(MOVE_HEAD).last(),
        Some(&(before.end, durable))
    );
    let prefix = rig.door.stream(MOVE_HEAD);
    assert_eq!(
        &prefix.1[before.end as usize..],
        &snapshot[..door::PAYLOAD_CAP]
    );

    if matches!(after, AfterLostCursor::Rewrite) {
        let changed = line.replacen('n', "z", 1);
        std::fs::write(&new, format!("{changed}\n{{\"replacement_tail\":true}}\n")).unwrap();
        driver.settle().await;
        assert_eq!(
            driver.stopped(MOVE_HEAD).unwrap().0,
            "agent_stream_partial_frame_changed"
        );
        assert_eq!(rig.door.stream(MOVE_HEAD), prefix);
        return;
    }

    if matches!(after, AfterLostCursor::Restart) {
        drop(driver);
        driver = open(rig.door.clone());
    }
    let later = b"{\"next_turn\":true}\n";
    append(&new, &[r#"{"next_turn":true}"#]);
    driver.settle().await;
    assert_eq!(driver.stopped(MOVE_HEAD), None);
    let snapshot_end = before.end + snapshot.len() as u64;
    assert_eq!(
        rig.door.checkpoints(MOVE_HEAD).get(&before.end),
        Some(&snapshot_end)
    );
    assert!(rig
        .door
        .records(MOVE_HEAD)
        .contains(&(durable, snapshot_end)));
    let mut expected = snapshot;
    expected.extend(frame::encode(Kind::FileAppend, later));
    let saved = driver.cursors().load(MOVE_HEAD).unwrap().unwrap();
    assert_eq!(saved.end, before.end + expected.len() as u64);
    assert!(saved.partial.is_none());
    assert!(rig.door.stream(MOVE_HEAD) == (before.end, expected));
}

#[tokio::test]
async fn a_lost_unconfirmed_edit_is_resent_after_engram_rewinds() {
    let session = "record-edit-rewind";
    let (rig, db) = record_rig_with(StandInDoor::new(), session);
    let container = container_ref(session);
    db.put("msg_1", "user", 1, 10, r#"{"text":"before"}"#);
    let original = db.expected();
    let mut driver = rig.driver(pacing(), false);
    driver.settle().await;
    let covered = rig.stored(session);
    assert!(covered.covered);
    assert_eq!(covered.cloud, covered.end);
    assert_eq!(rig.replay(session).records, original);

    db.put("msg_1", "user", 1, 11, r#"{"text":"edited version"}"#);
    note(&rig.store, session, Change::Finished);
    driver.settle().await;
    assert!(rig.stored(session).end > covered.end);
    assert_eq!(rig.replay(session).records, db.expected());

    rig.door.lose_unconfirmed(&container);
    assert_eq!(rig.replay(session).records, original);
    db.put("msg_2", "user", 2, 12, r#"{"text":"new turn"}"#);
    driver.settle().await;

    assert_eq!(driver.stopped(session), None);
    assert!(
        rig.replay(session).records == db.expected(),
        "the backed-up record edit was lost"
    );
}

#[tokio::test]
async fn an_unavailable_first_fill_yields_to_a_healthy_head() {
    let session = "records-first-fill";
    let (mut rig, _db) = record_rig_with(StandInDoor::uploading(), session);
    Arc::get_mut(&mut rig.hosts).unwrap().1 = true;
    let file = "file-first-fill";
    let path = rig.file_head(file, "healthy.jsonl", 0);
    append(&path, &[r#"{"healthy":true}"#]);
    let backoff = Duration::from_secs(60);
    let mut driver = rig.driver(
        Pacing {
            backoff_start: backoff,
            backoff_max: backoff,
            ..pacing()
        },
        false,
    );
    let runs_again = driver.round().await;
    assert!(driver.cursor(session).is_none());
    assert!(
        driver.cursor(file).is_none(),
        "the newer head gets to try first"
    );
    driver.settle().await;
    assert_eq!(rig.replay(file).file, std::fs::read(&path).unwrap());
    assert!(rig.stored(file).covered);
    assert!(
        runs_again,
        "the producer should not sleep while another fill can run"
    );
    assert_eq!(
        driver.stopped(session),
        None,
        "the unavailable head can retry later"
    );
}

#[tokio::test]
async fn a_steady_records_pass_only_reads_digests_for_rows_under_review() {
    use std::sync::atomic::Ordering;

    let session = "record-index-work";
    let (rig, db) = record_rig_with(StandInDoor::uploading(), session);
    for seq in 1..=256 {
        db.put(
            &format!("msg_{seq}"),
            "user",
            seq,
            seq,
            r#"{"text":"first fill"}"#,
        );
    }
    let mut driver = rig.driver(pacing(), false);
    driver.settle().await;
    let index = driver.cursors();
    index.digest_rows_read.store(0, Ordering::Relaxed);
    index.byte_total_scans.store(0, Ordering::Relaxed);
    db.put(
        "msg_256",
        "user",
        256,
        257,
        r#"{"text":"edited and longer"}"#,
    );
    db.put("msg_257", "user", 257, 258, r#"{"text":"new turn"}"#);
    driver.settle().await;
    assert_eq!(rig.replay(session).records, db.expected());
    let index = driver.cursors();
    let reads = index.digest_rows_read.load(Ordering::Relaxed);
    let scans = index.byte_total_scans.load(Ordering::Relaxed);
    assert!(
        (1..=64).contains(&reads) && scans == 0,
        "a steady pass read {reads} digests and did {scans} whole-index byte scans"
    );
    let expected_bytes: u64 = db
        .expected()
        .iter()
        .map(|(_, payload)| payload.len() as u64)
        .sum();
    assert_eq!(index.message_bytes(session).unwrap(), expected_bytes);

    let removed_bytes = db.expected().last().unwrap().1.len() as u64;
    db.0.execute("DELETE FROM session_message WHERE seq = 257", [])
        .unwrap();
    note(&rig.store, session, Change::Removed);
    driver.settle().await;
    assert_eq!(rig.replay(session).records, db.expected());
    let index = driver.cursors();
    assert_eq!(
        index.message_bytes(session).unwrap(),
        expected_bytes - removed_bytes
    );
    assert_eq!(index.byte_total_scans.load(Ordering::Relaxed), 0);
}

/// A first fill compares the rows it sent once, not on each of its passes. It does so before
/// the stream is covered, also when that happens early because the window is full.
#[tokio::test]
async fn a_first_fill_compares_the_rows_it_sent_once_before_it_is_covered() {
    use std::sync::atomic::Ordering;

    const ROWS: i64 = 256;
    let session = "record-fill-work";
    let whole = Pacing::default().first_fill_window;
    for first_fill_window in [whole, 64 * 1024] {
        let (rig, db) = record_rig_with(StandInDoor::new(), session);
        let rest = "x".repeat(1000);
        let message = |text: &str| format!(r#"{{"time":{{"created":1}},"text":"{text}{rest}"}}"#);
        for seq in 1..=ROWS {
            db.put(&format!("msg_{seq}"), "user", seq, seq, &message("first"));
        }
        let paced = Pacing {
            pass_budget: 16 * 1024,
            first_fill_window,
            ..pacing()
        };
        let mut driver = rig.driver(paced, false);
        driver.round().await;
        driver.round().await;
        let begun = rig.stored(session);
        assert!(begun.end > 0 && !begun.covered);
        db.put("msg_1", "user", 1, 1000, &message("edited"));
        db.0.execute("DELETE FROM session_message WHERE id = 'msg_2'", [])
            .unwrap();
        let mut edit_held = false;
        let mut rounds = 0;
        while !rig.stored(session).covered {
            assert!(rounds < 64, "the fill was never covered");
            // The round that ends the cover sends more, so look at the stream before it.
            edit_held = rig.replay(session).records[0] == db.expected()[0];
            driver.round().await;
            rounds += 1;
        }
        assert!(edit_held, "the stream was covered without the edit");
        if first_fill_window == whole {
            assert!(rig.replay(session).records == db.expected());
            let reads = driver.cursors().digest_rows_read.load(Ordering::Relaxed);
            assert!(
                reads <= 2 * ROWS as usize,
                "filling {ROWS} rows compared {reads} of them"
            );
        }
    }
}

/// An OpenCode 2 server that takes imports into the rig's database.
struct Server {
    database: std::path::PathBuf,
    version: Mutex<String>,
    /// How many of the last messages of an import it loses.
    loses: std::sync::atomic::AtomicUsize,
    /// An import was started and never found whole, as the store's list says.
    importing: std::sync::atomic::AtomicBool,
    heads: Arc<FixedHeads>,
}

impl Server {
    fn open(&self) -> rusqlite::Connection {
        rusqlite::Connection::open(&self.database).unwrap()
    }

    fn ids(&self) -> Vec<String> {
        let db = self.open();
        let mut statement = db
            .prepare("SELECT id FROM session_message ORDER BY seq")
            .unwrap();
        let ids = statement.query_map([], |row| row.get(0)).unwrap();
        ids.collect::<Result<_, _>>().unwrap()
    }
}

#[async_trait::async_trait]
impl restore::ImportHost for Server {
    async fn holds(&self, _server: &str, _native: &str) -> Result<bool, String> {
        Ok(!self.ids().is_empty())
    }
    async fn version(&self, _server: &str) -> Result<String, String> {
        Ok(self.version.lock().unwrap().clone())
    }
    async fn import(&self, _server: &str, body: Vec<u8>) -> Result<Value, String> {
        assert!(
            self.ids().is_empty(),
            "what a stop left is taken back first"
        );
        assert!(self.importing.load(std::sync::atomic::Ordering::SeqCst));
        let body: Value = serde_json::from_slice(&body).unwrap();
        let messages = body["messages"].as_array().unwrap();
        let loses = self.loses.swap(0, std::sync::atomic::Ordering::SeqCst);
        let db = Database(self.open());
        for (seq, message) in messages[..messages.len() - loses].iter().enumerate() {
            let text = |member: &str| message[member].as_str().unwrap().to_owned();
            let (seq, data) = (seq as i64 + 1, message.to_string());
            db.put(&text("id"), &text("type"), seq, seq, &data);
        }
        Ok(json!({"id": body["info"]["id"]}))
    }
    async fn start(&self, _server: &str) -> Result<(), String> {
        Ok(())
    }
    async fn remove(&self, _server: &str, native: &str) -> Result<(), String> {
        let gone = "DELETE FROM session_message WHERE session_id=?1";
        self.open().execute(gone, [native]).unwrap();
        Ok(())
    }
}

impl restore::RestoreHeads for Server {
    fn head(&self, session_ref: &str) -> Option<Head> {
        restore::RestoreHeads::head(self.heads.as_ref(), session_ref)
    }
    fn importing(&self, _: &str) -> Result<bool, crate::Error> {
        Ok(self.importing.load(std::sync::atomic::Ordering::SeqCst))
    }
    fn begin_import(&self, _: &str) -> Result<(), crate::Error> {
        self.importing
            .store(true, std::sync::atomic::Ordering::SeqCst);
        Ok(())
    }
}

fn server(rig: &Rig, version: &str) -> (Arc<Server>, Restorer) {
    let server = Arc::new(Server {
        database: rig.dir.path().join("opencode.db"),
        version: Mutex::new(version.into()),
        loses: Default::default(),
        importing: Default::default(),
        heads: rig.heads.clone(),
    });
    let restorer = Restorer {
        door: Door::new(rig.door.clone() as Arc<dyn Transport>),
        cursors: Arc::new(cursor::Cursors::open(rig.store.clone()).unwrap()),
        move_cursors: None,
        heads: server.clone(),
        journals: None,
        opencode2: Some(server.clone()),
        residence: Default::default(),
    }
    .with_move_cursors(rig.store.clone())
    .unwrap();
    (server, restorer)
}

const TEXT: &str = r#"{"time":{"created":1,"completed":1},"text":"hello"}"#;

/// OpenCode's import isn't known to be all or nothing, so nobody goes on in half a chat.
#[tokio::test]
async fn half_an_import_is_taken_back_and_made_whole() {
    let (rig, db) = record_rig_with(StandInDoor::uploading(), MOVE_HEAD);
    for seq in 1..=3 {
        db.put(&format!("msg_{seq}"), "user", seq, seq, TEXT);
    }
    let naming = ContainerNaming::SessionRef;
    let mut driver = rig.driver_with_naming(rig.door.clone(), pacing(), false, naming);
    driver.settle().await;
    drop(driver);
    let whole = ["msg_1", "msg_2", "msg_3"];
    let (server, restorer) = server(&rig, "test-1");
    let streams = restorer.streams(MOVE_HEAD).unwrap();

    // A stop in the middle of the import left two messages.
    db.0.execute("DELETE FROM session_message WHERE seq=3", [])
        .unwrap();
    server
        .importing
        .store(true, std::sync::atomic::Ordering::SeqCst);
    restorer.bring_back(&streams).await.unwrap();
    assert_eq!(server.ids(), whole);
    // A stop after a whole import leaves nothing to do.
    restorer.bring_back(&streams).await.unwrap();
    assert_eq!(server.ids(), whole);

    db.0.execute("DELETE FROM session_message", []).unwrap();
    server.loses.store(1, std::sync::atomic::Ordering::SeqCst);
    let refused = restorer.bring_back(&streams).await.unwrap_err();
    assert_eq!(refused.code, "agent_stream_import_incomplete");
    assert!(server.ids().is_empty(), "half a chat was left");
    restorer.bring_back(&streams).await.unwrap();
    assert_eq!(server.ids(), whole);
}

/// [`Server`], whose answer to the first import is lost.
struct Unheard(Arc<Server>, std::sync::atomic::AtomicBool);

#[async_trait::async_trait]
impl restore::ImportHost for Unheard {
    async fn holds(&self, server: &str, native: &str) -> Result<bool, String> {
        self.0.holds(server, native).await
    }
    async fn version(&self, server: &str) -> Result<String, String> {
        self.0.version(server).await
    }
    async fn import(&self, server: &str, body: Vec<u8>) -> Result<Value, String> {
        let answer = self.0.import(server, body).await;
        match self.1.swap(false, std::sync::atomic::Ordering::SeqCst) {
            true => Err("the server stopped".into()),
            false => answer,
        }
    }
    async fn start(&self, server: &str) -> Result<(), String> {
        self.0.start(server).await
    }
    async fn remove(&self, server: &str, native: &str) -> Result<(), String> {
        self.0.remove(server, native).await
    }
}

/// The operator restores a chat whose data were lost while the store stayed whole. The import
/// stops half way. Nobody can go on in the half chat, and the next restore must not take it for
/// the whole one.
#[tokio::test]
async fn an_operators_import_that_stopped_half_way_is_made_whole_by_the_next() {
    use crate::runner::host::OPENCODE2;
    use crate::runner::{stand_in, store::harness_content::ContentLocator};
    use crate::test_assembly::StoreAssembly as _;
    let f = stand_in::fixture_for(OPENCODE2);
    let owner = stand_in::owner();
    let first = json!({"prompt":"hello", "send_id":"first"});
    f.call(&owner, "session.send", first).await.unwrap();
    let key = owner.session_ref().unwrap();
    f.handover_finished(&key).await;

    let (rig, db) = record_rig_with(StandInDoor::uploading(), &key);
    for seq in 1..=3 {
        db.put(&format!("msg_{seq}"), "user", seq, seq, TEXT);
    }
    let naming = ContainerNaming::SessionRef;
    let mut driver = rig.driver_with_naming(rig.door.clone(), pacing(), false, naming);
    driver.settle().await;
    drop(driver);

    // The runner's record names another server, whose database is empty.
    let folder = f._dir.path().join("server").display().to_string();
    let database = sources::opencode2_database(&folder);
    std::fs::create_dir_all(database.parent().unwrap()).unwrap();
    let empty = rusqlite::Connection::open(&database).unwrap();
    empty.execute_batch(OPENCODE2_SCHEMA).unwrap();
    let mut record = f.runner.session(&key).unwrap().unwrap();
    record.content = Some(ContentLocator::Opencode2 {
        session: "ses_1".into(),
        server: folder,
    });
    record.project_root = f._dir.path().display().to_string();
    record.launch.project_root = record.project_root.clone();
    crate::runner::store::Store::open(f.store.clone())
        .unwrap()
        .write(&key, |tx| tx.put_session(&record, 1))
        .unwrap();

    let server = Arc::new(Server {
        database,
        version: Mutex::new("test-1".into()),
        loses: 1.into(),
        // The marks that count here are the store's.
        importing: true.into(),
        heads: rig.heads.clone(),
    });
    let host = Arc::new(Unheard(server.clone(), true.into()));
    // The store of the rig holds the streams' cursors, and the runner's the chat's records.
    let restorer = Restorer::new(rig.store.clone(), rig.door.clone(), &f.runner, Some(host))
        .unwrap()
        .with_move_cursors(rig.store.clone())
        .unwrap();
    let restore = async || {
        let request = RestoreRequest {
            dry_run: false,
            sessions: Some(vec![key.clone()]),
        };
        restorer.run(request).await.unwrap()["sessions"][0].clone()
    };
    let importing = || bring_back::importing(&f.store, &key).unwrap();

    let stopped = restore().await;
    assert_eq!(
        stopped["refused"]["code"], "opencode2_import_refused",
        "{stopped}"
    );
    assert_eq!(server.ids(), ["msg_1", "msg_2"]);
    assert!(importing());
    // A start would finish the import by itself.
    assert!(bring_back::waiting(&f.store).unwrap().contains_key(&key));
    let next = json!({"prompt":"go on", "send_id":"next"});
    let refused = f.call(&owner, "session.send", next).await.unwrap_err();
    assert_eq!(refused.code, "session_restoring");

    let whole = restore().await;
    assert_eq!(whole["action"], "rebuilt", "{whole}");
    assert_eq!(server.ids(), ["msg_1", "msg_2", "msg_3"]);
    assert!(!importing());
    assert!(bring_back::waiting(&f.store).unwrap().is_empty());
    assert!(!f.runner.is_returning(&key));
    assert_eq!(restore().await["action"], "present");
}

struct Versioned(Arc<FixedHosts>, Mutex<&'static str>);

#[async_trait::async_trait]
impl Hosts for Versioned {
    async fn session_info(&self, server: &str, native: &str) -> Result<Option<Vec<u8>>, String> {
        self.0.session_info(server, native).await
    }
    async fn version(&self, _: &Head) -> Option<String> {
        Some((*self.1.lock().unwrap()).into())
    }
}

/// A chat begun under one OpenCode version and written on by newer ones goes only to a
/// server that is at least as new as the last of them.
#[tokio::test]
async fn a_stream_says_which_server_version_wrote_it_last() {
    let (rig, db) = record_rig_with(StandInDoor::uploading(), MOVE_HEAD);
    let hosts = Arc::new(Versioned(rig.hosts.clone(), Mutex::new("2.6.1")));
    let notes = || {
        let (floor, bytes) = rig.door.stream(MOVE_HEAD);
        let frames = Decoder::new(floor).feed(&bytes).unwrap();
        let notes = frames
            .iter()
            .filter(|frame| frame.kind == Kind::RecordRemove);
        notes
            .filter_map(|frame| version::noted(&frame.payload))
            .collect::<Vec<_>>()
    };
    for (seq, version) in ["2.6.1", "2.6.1", "2.6.7", "2.6.7"].into_iter().enumerate() {
        *hosts.1.lock().unwrap() = version;
        let seq = seq as i64 + 1;
        db.put(&format!("msg_{seq}"), "user", seq, seq, TEXT);
        // Each time a new start, which knows of the earlier note from the store.
        let parts = rig.parts(
            rig.door.clone(),
            pacing(),
            false,
            ContainerNaming::SessionRef,
        );
        let mut driver = Driver::new(Parts {
            hosts: hosts.clone(),
            ..parts
        })
        .unwrap();
        driver.settle().await;
        assert_eq!(driver.stopped(MOVE_HEAD), None);
    }
    assert_eq!(notes(), ["2.6.7"]);

    db.0.execute("DELETE FROM session_message", []).unwrap();
    let (server, restorer) = server(&rig, "2.6.4");
    let streams = restorer.streams(MOVE_HEAD).unwrap();
    let refused = restorer.bring_back(&streams).await.unwrap_err();
    assert_eq!(refused.code, "agent_stream_host_version_differs");
    assert!(server.ids().is_empty());
    *server.version.lock().unwrap() = "2.7.0".into();
    restorer.bring_back(&streams).await.unwrap();
    assert_eq!(server.ids(), ["msg_1", "msg_2", "msg_3", "msg_4"]);
}
