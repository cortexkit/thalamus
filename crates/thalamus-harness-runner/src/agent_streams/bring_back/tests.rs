use super::*;
use crate::agent_streams::cursor::Cursors;
use crate::agent_streams::producer::{Driver, FileHosts, Parts, RunnerHeads};
use crate::agent_streams::stand_in::StandInDoor;
use crate::agent_streams::{ContainerNaming, Pacing};
use crate::runner::host::PI;
use crate::runner::stand_in::{self, Fixture};
use crate::runner::store::harness_content::ContentLocator;
use crate::runner::{route_session_ref, Binding, Refusal};
use crate::test_assembly::StoreAssembly as _;
use std::sync::atomic::Ordering::SeqCst;

mod arrival;
mod moved_stream;
mod places;

const AGENT: &str = "agent_example";
/// The cut of a move that is long over.
const EARLIER_CUT: &str = "00000000000000000000000000000041";

/// Agents and Projects: what it answers for each session, `not_registered` for others.
#[derive(Default)]
struct Agents {
    answers: Mutex<HashMap<String, Result<Value, DoorError>>>,
    asked: Mutex<Vec<String>>,
}

#[async_trait::async_trait]
impl Residence for Agents {
    async fn residence(&self, session: &str) -> Result<Value, DoorError> {
        self.asked.lock().unwrap().push(session.to_owned());
        let answers = self.answers.lock().unwrap();
        let answer = answers.get(session).cloned();
        answer.unwrap_or_else(|| Ok(json!({"state": "not_registered"})))
    }
}

struct Rig {
    f: Fixture,
    door: Arc<StandInDoor>,
    agents: Arc<Agents>,
}

fn binding(name: &str) -> Binding {
    let mut binding = stand_in::owner();
    binding.identity = subc_protocol::BindIdentity::new(PI, name);
    binding
}

fn reference(name: &str) -> String {
    route_session_ref(PI, name)
}

impl Rig {
    /// Pi chats that ask for a backup, the last one used last, all of them streamed.
    async fn streaming(names: &[&str]) -> Self {
        let f = stand_in::fixture_for(PI);
        let start = json!({"prompt":"hello", "send_id":"first", "retention_policy":
            {"keep":"forever", "archive_after_days":0, "backup":true, "request_dumps":false}});
        let first = binding("pattern");
        f.call(&first, "session.send", start).await.unwrap();
        let pattern = first.session_ref().unwrap();
        f.handover_finished(&pattern).await;
        let rig = Self {
            f,
            door: Arc::new(StandInDoor::uploading()),
            agents: Arc::default(),
        };
        let mut record = rig.f.runner.session(&pattern).unwrap().unwrap();
        let folder = rig.folder("project");
        record.project_root.clone_from(&folder);
        record.launch.project_root = folder;
        for (at, name) in names.iter().enumerate() {
            std::fs::write(rig.file(name), format!("{{\"chat\":\"{name}\"}}\n")).unwrap();
            record.session = (*name).to_owned();
            record.content = Some(ContentLocator::Pi {
                file: rig.file(name),
                session: format!("native-{name}"),
            });
            record.last_activity = at as u64 + 1;
            rig.put(name, &record);
        }
        rig.producer(false).settle().await;
        for name in names {
            assert!(!rig.door.stream(&reference(name)).1.is_empty());
        }
        rig
    }

    fn put(&self, name: &str, record: &SessionRecord) {
        crate::runner::store::Store::open(self.f.store.clone())
            .unwrap()
            .write(&reference(name), |tx| tx.put_session(record, 1))
            .unwrap();
    }

    fn change(&self, name: &str, change: impl FnOnce(&mut SessionRecord)) {
        let mut record = self.f.runner.session(&reference(name)).unwrap().unwrap();
        change(&mut record);
        self.put(name, &record);
    }

    /// Chat `name` had come to its computer by a move, long ago.
    fn arrived_once(&self, name: &str) {
        let metadata = json!({"folder":{"project":"the-project","path":"/here"}, "kind":"pi",
            "native":format!("native-{name}"), "agent":"agent-1", "version":"1.11.0",
            "digest":{"end":1, "digest":"d", "floor":0, "midstate":{"chaining":"c", "tail":""}},
            "billing_cut":{"bytes":9}});
        let session = reference(name);
        self.f
            .store
            .with_conn_fenced(|tx| {
                tx.execute(
                    "INSERT INTO runner_move_cut VALUES (?1,'[]','activated')",
                    [EARLIER_CUT],
                )?;
                tx.execute(
                    "INSERT INTO runner_move_receive VALUES (?1,?2,?3,?4,1)",
                    params![
                        session,
                        EARLIER_CUT,
                        format!("native-{name}"),
                        metadata.to_string()
                    ],
                )
            })
            .unwrap();
    }

    /// The folder `name` of this computer, which is made if it isn't there.
    fn folder(&self, name: &str) -> String {
        let folder = self.f._dir.path().canonicalize().unwrap().join(name);
        std::fs::create_dir_all(&folder).unwrap();
        folder.to_str().unwrap().to_owned()
    }

    fn file(&self, name: &str) -> PathBuf {
        self.f._dir.path().join(format!("{name}.jsonl"))
    }

    fn producer(&self, restored: bool) -> Driver {
        Driver::new(Parts {
            store: self.f.store.clone(),
            door: self.door.clone(),
            heads: Arc::new(RunnerHeads::new(self.f.store.clone(), &self.f.runner)),
            hosts: Arc::new(FileHosts("1".into())),
            pacing: Pacing {
                backoff_start: Duration::ZERO,
                backoff_max: Duration::ZERO,
                poll: Duration::ZERO,
                sweep: Duration::ZERO,
                ..Pacing::default()
            },
            naming: ContainerNaming::SessionRef,
            restored,
            stops: Arc::new(|_| {}),
        })
        .unwrap()
    }

    /// The computer is lost: the chats' files are gone, and Engram holds them in the cloud
    /// only. The store comes back from the backup, and the module starts.
    fn lose(&mut self, names: &[&str]) {
        for name in names {
            std::fs::remove_file(self.file(name)).unwrap();
            self.door.keep_only_in_cloud(&reference(name));
        }
        assert!(self.start(true));
    }

    fn start(&mut self, restored: bool) -> bool {
        let listed = prepare(&self.f.store, restored).unwrap();
        self.f.restart();
        listed
    }

    fn worker(&self) -> Worker {
        let restorer = Restorer::new(
            self.f.store.clone(),
            self.door.clone(),
            &self.f.runner,
            None,
        )
        .unwrap()
        .with_move_cursors(self.f.store.clone())
        .unwrap();
        Worker::new(
            self.f.store.clone(),
            self.door.clone(),
            self.agents.clone(),
            Arc::new(restorer),
            &self.f.runner,
        )
    }

    /// Take every chat whose turn it is now.
    async fn work(&self, worker: &Worker) -> Option<u64> {
        for _ in 0..100 {
            match worker.step().await.unwrap() {
                Some(0) => {}
                rest => return rest,
            }
        }
        panic!("the worker never rests");
    }

    async fn send(&self, name: &str) -> Result<Value, Refusal> {
        let send = json!({"prompt":"go on", "send_id":"next"});
        self.f.call(&binding(name), "session.send", send).await
    }

    fn whole(&self, name: &str) -> bool {
        std::fs::read(self.file(name))
            .is_ok_and(|bytes| bytes == format!("{{\"chat\":\"{name}\"}}\n").as_bytes())
    }

    fn row(&self, name: &str) -> Option<Row> {
        let rows = rows(&self.f.store).unwrap();
        rows.into_iter().find(|row| row.session == reference(name))
    }

    fn health(&self, worker: &Worker) -> Status {
        worker.status.lock().unwrap().clone()
    }

    fn residence(&self, name: &str, answer: Result<Value, DoorError>) {
        let mut answers = self.agents.answers.lock().unwrap();
        answers.insert(name.into(), answer);
    }

    /// Everything the store holds for the chat, as text, by table.
    fn records(&self, name: &str) -> BTreeMap<String, Vec<String>> {
        let key = reference(name);
        self.f
            .store
            .with_read(|conn| {
                let mut found = BTreeMap::new();
                for table in crate::move_sessions::tables_of(conn)? {
                    let columns = crate::move_sessions::columns_of(conn, &table)?;
                    let named = ["session_ref", "session_id", "session"];
                    let Some(column) = named.iter().find(|name| columns.iter().any(|c| c == *name))
                    else {
                        continue;
                    };
                    let mut query = conn.prepare(&format!(
                        "SELECT * FROM {} WHERE {column}=?1",
                        crate::move_sessions::quote(&table)
                    ))?;
                    let rows: Vec<String> = query
                        .query_map([&key], |row| {
                            let cells: Vec<_> = (0..columns.len())
                                .map(|at| row.get::<_, rusqlite::types::Value>(at))
                                .collect::<rusqlite::Result<_>>()?;
                            Ok(format!("{cells:?}"))
                        })?
                        .collect::<rusqlite::Result<_>>()?;
                    if !rows.is_empty() {
                        found.insert(table, rows);
                    }
                }
                Ok(found)
            })
            .unwrap()
    }

    fn streams(&self, names: &[&str]) -> Vec<(u64, Vec<u8>)> {
        let stream = |name: &&str| self.door.stream(&reference(name));
        names.iter().map(stream).collect()
    }
}

/// While a chat is away its stream is left alone, and afterwards it goes on where it was.
#[tokio::test]
async fn a_missing_chat_leaves_its_stream_alone_and_comes_back_whole() {
    let mut rig = Rig::streaming(&["a", "b"]).await;
    let before = rig.streams(&["a", "b"]);
    rig.lose(&["a"]);
    let admits = rig.door.calls("session.admit");
    // Nothing of the chat is there, or an empty one, or half of one.
    for held in [None, Some(""), Some("{\"half\":1}\n")] {
        if let Some(held) = held {
            std::fs::write(rig.file("a"), held).unwrap();
        }
        rig.producer(true).settle().await;
        assert_eq!(rig.streams(&["a", "b"]), before, "{held:?}");
        assert_eq!(rig.door.calls("session.admit"), admits, "{held:?}");
    }
    std::fs::remove_file(rig.file("a")).unwrap();

    // A read and a send are refused, and may be repeated. No chat starts meanwhile.
    let refused = rig.send("a").await.unwrap_err();
    assert_eq!(refused.code, "session_restoring");
    assert_eq!(
        refused.message,
        "This chat is being brought back from the backup."
    );
    assert!(refused.detail.unwrap()["retry_after_ms"].as_u64().unwrap() > 0);
    let read = rig.f.call(&binding("a"), "session.head", json!({})).await;
    assert_eq!(read.unwrap_err().code, "session_restoring");
    assert!(!rig.f.runner.is_returning(&reference("b")));

    let worker = rig.worker();
    assert_eq!(rig.work(&worker).await, None);
    assert!(rig.whole("a"));
    assert!(!rig.f.runner.is_returning(&reference("a")));
    if let Err(refused) = rig.send("a").await {
        assert_ne!(refused.code, "session_restoring");
    }

    // The new computer's Engram knows nothing of the stream until the first write.
    let mut producer = rig.producer(true);
    producer.settle().await;
    assert_eq!(rig.streams(&["a", "b"]), before);
    let mut more = std::fs::read(rig.file("a")).unwrap();
    more.extend_from_slice(b"{\"next\":1}\n");
    std::fs::write(rig.file("a"), &more).unwrap();
    producer.settle().await;
    let mut expected = before[0].1.clone();
    expected.extend(crate::agent_streams::frame::encode(
        crate::agent_streams::frame::Kind::FileAppend,
        b"{\"next\":1}\n",
    ));
    assert_eq!(rig.streams(&["a"]), [(0, expected)]);
    assert_eq!(producer.stopped(&reference("a")), None);
}

#[tokio::test]
async fn an_ordinary_start_brings_nothing_back() {
    let mut rig = Rig::streaming(&["a"]).await;
    std::fs::remove_file(rig.file("a")).unwrap();
    assert!(!rig.start(false));
    assert!(rows(&rig.f.store).unwrap().is_empty());
    assert!(!rig.f.runner.is_returning(&reference("a")));
    assert_eq!(rig.work(&rig.worker()).await, None);
    assert!(!rig.file("a").exists());
}

/// A stop before the list is written, and one between two chats.
#[tokio::test]
async fn the_list_outlives_a_restart_at_any_point() {
    let mut rig = Rig::streaming(&["a", "b"]).await;
    for name in ["a", "b"] {
        std::fs::remove_file(rig.file(name)).unwrap();
    }
    rig.f.store.with_conn_fenced(|tx| owe(tx)).unwrap();
    assert!(rig.start(false), "the restore was found before the stop");
    assert_eq!(rig.worker().step().await.unwrap(), Some(0));
    assert!(rig.whole("b") && !rig.file("a").exists());

    assert!(rig.start(false));
    assert!(rig.f.runner.is_returning(&reference("a")));
    assert_eq!(rig.send("a").await.unwrap_err().code, "session_restoring");
    assert!(!rig.f.runner.is_returning(&reference("b")));
    assert_eq!(rig.work(&rig.worker()).await, None);
    assert!(rig.whole("a"));
    assert!(!rig.start(false));
}

#[tokio::test]
async fn the_newest_chat_comes_first_and_the_one_that_is_asked_for_before_it() {
    let names = ["a", "b", "c"];
    let mut rig = Rig::streaming(&names).await;
    rig.lose(&names);
    let worker = rig.worker();
    rig.send("a").await.unwrap_err();
    for back in ["a", "c", "b"] {
        assert!(!rig.file(back).exists());
        assert_eq!(worker.step().await.unwrap(), Some(0));
        assert!(rig.whole(back), "{back}");
    }
}

/// The first start on a new computer has read nothing of the restored store yet, so the parts
/// that a record names are in the store alone.
#[tokio::test]
async fn a_chat_is_listed_before_anything_of_the_store_was_read() {
    use crate::runner::store::session_parts::{digests_in, forget_in_memory};
    let rig = Rig::streaming(&["chat"]).await;
    let parts = |rig: &Rig| {
        let record: String = rig
            .f
            .store
            .with_read(|conn| {
                conn.query_row(
                    "SELECT record FROM harness_runner_session WHERE session_ref=?1",
                    [reference("chat")],
                    |row| row.get(0),
                )
            })
            .unwrap();
        digests_in(&record)
    };
    let before = parts(&rig);
    // Words that no other test's chat has, whose parts this process may still use.
    let only_here = format!("system text {}", uuid::Uuid::new_v4());
    rig.change("chat", |record| {
        record.launch.bootstrap.make_mut().system = Some(only_here)
    });
    let own: std::collections::BTreeSet<_> = parts(&rig).difference(&before).cloned().collect();
    assert!(!own.is_empty());
    std::fs::remove_file(rig.file("chat")).unwrap();
    forget_in_memory(&own);
    assert!(prepare(&rig.f.store, true).unwrap());
    assert!(rig.row("chat").is_some());
}

/// Chats that are over here, or that nobody backs up.
#[tokio::test]
async fn only_living_chats_that_are_backed_up_are_listed() {
    let names = ["living", "released", "expired", "unasked"];
    let mut rig = Rig::streaming(&names).await;
    rig.change("released", |record| {
        record.released = Some(cortexkit_role_llm_runner::session_retention::Released::new(
            1, 1,
        ))
    });
    rig.change("expired", |record| record.expired_at = Some(1));
    rig.change("unasked", |record| record.retention_policy = None);
    rig.lose(&names);
    assert_eq!(rows(&rig.f.store).unwrap().len(), 1);
    assert_eq!(rig.work(&rig.worker()).await, None);
    assert!(rig.whole("living"));
    for name in &names[1..] {
        assert!(!rig.file(name).exists(), "{name}");
    }
}

/// The store may be a copy from before or after a chat left. Its newest record says that it
/// went to another computer, or goes on in another session since it changed its harness.
#[tokio::test]
async fn a_chat_that_went_away_is_not_brought_back() {
    use crate::runner::store::sealed_moves;

    const CUT: &str = "0123456789abcdef0123456789abcdef";
    let names = ["stayed", "moved", "switched"];
    let mut rig = Rig::streaming(&names).await;
    rig.f
        .store
        .with_conn_fenced(|tx| {
            tx.execute(
                "INSERT INTO runner_move_cut VALUES (?1, '[]', 'released')",
                [CUT],
            )?;
            tx.execute(
                "INSERT INTO runner_move_freeze VALUES (?1, ?2, 'moved', 'native-moved')",
                [reference("moved").as_str(), CUT],
            )?;
            sealed_moves::begin(tx, "switch", "move", &reference("switched"))?;
            sealed_moves::mark_left(tx, "switch", 1)
        })
        .unwrap();
    rig.lose(&names);
    let listed = rows(&rig.f.store).unwrap();
    assert_eq!(listed.len(), 1, "{listed:?}");
    assert_eq!(rig.work(&rig.worker()).await, None);
    assert!(rig.whole("stayed"));
    assert!(!rig.file("moved").exists() && !rig.file("switched").exists());
}

/// A chat that is over while it waits.
#[tokio::test]
async fn a_chat_that_ends_while_it_waits_is_not_brought_back() {
    let mut rig = Rig::streaming(&["a"]).await;
    let ended = {
        let mut record = rig.f.runner.session(&reference("a")).unwrap().unwrap();
        record.expired_at = Some(1);
        serde_json::to_string(&record).unwrap()
    };
    rig.lose(&["a"]);
    rig.f
        .store
        .with_conn_fenced(|tx| {
            tx.execute(
                "UPDATE harness_runner_session SET record=?2, updated_at=updated_at+1
                 WHERE session_ref=?1",
                params![reference("a"), ended],
            )
        })
        .unwrap();
    assert_eq!(rig.work(&rig.worker()).await, None);
    assert!(!rig.file("a").exists());
    assert!(!rig.f.runner.is_returning(&reference("a")));
}

#[tokio::test]
async fn a_chat_that_is_used_elsewhere_is_not_brought_back() {
    let mut rig = Rig::streaming(&["a"]).await;
    rig.lose(&["a"]);
    let before = rig.streams(&["a"]);
    let worker = rig.worker();
    for (status, name) in [
        (
            json!({"place":"another_computer", "inUse":false, "computerName":"Example"}),
            Some("Example"),
        ),
        (json!({"place":"moved_away", "inUse":false}), None),
        // An answer from a later Engram must not bring the chat back a second time.
        (json!({"place":"somewhere_new"}), None),
    ] {
        rig.door.set_status(&reference("a"), status);
        assert_eq!(rig.work(&worker).await, Some(REST));
        assert!(!rig.file("a").exists());
        let refused = rig.send("a").await.unwrap_err();
        assert_eq!(refused.code, "session_held_elsewhere");
        if let Some(name) = name {
            assert_eq!(refused.message, format!("This chat is in use on {name}."));
        }
        let health = rig.health(&worker);
        assert_eq!(health.failed, None, "it is no failure");
        assert_eq!(
            health.chats["in_use_elsewhere"],
            json!([{"session": reference("a"), "computer": name}])
        );
        rig.f.clock.fetch_add(REST, SeqCst);
    }
    rig.producer(true).settle().await;
    assert_eq!(rig.streams(&["a"]), before);
    // A restart keeps it closed, and it comes back once it may.
    assert!(rig.start(false));
    assert_eq!(
        rig.send("a").await.unwrap_err().code,
        "session_held_elsewhere"
    );
    rig.door.set_status(&reference("a"), Value::Null);
    assert_eq!(rig.work(&rig.worker()).await, None);
    assert!(rig.whole("a"));
}

/// The backup of such a chat can still be read, so the operator's restore must ask whether the
/// chat may come back.
#[tokio::test]
async fn the_operators_restore_leaves_a_chat_that_is_used_elsewhere_closed() {
    for agents in [false, true] {
        let mut rig = Rig::streaming(&["a"]).await;
        if agents {
            rig.change("a", |record| {
                record.launch.agent = Some(AGENT.into());
                record.retention_policy = None;
            });
        }
        rig.lose(&["a"]);
        if agents {
            // Its stream is free: only its agent says that it goes on elsewhere.
            let there = json!({"state":"elsewhere", "agent_id":AGENT, "holder_name":"Example"});
            rig.residence("a", Ok(there));
        } else {
            rig.door.set_status(
                &reference("a"),
                json!({"place":"another_computer", "inUse":false, "computerName":"Example"}),
            );
        }
        let worker = rig.worker();
        assert_eq!(rig.work(&worker).await, Some(REST));
        let row = rig.row("a");
        let restore = async || {
            let request = crate::agent_streams::restore::RestoreRequest {
                dry_run: false,
                sessions: Some(vec![reference("a")]),
            };
            let answer = worker.restorer.run(request).await.unwrap();
            answer["sessions"][0].clone()
        };
        let refused = restore().await;
        assert_eq!(
            refused["refused"],
            json!({"code":"session_held_elsewhere", "message":"This chat is in use on Example."}),
            "{refused}"
        );
        assert_eq!(rig.row("a"), row);
        assert!(!rig.file("a").exists());
        assert_eq!(rig.door.calls("session.read"), 0);
        assert_eq!(
            rig.send("a").await.unwrap_err().code,
            "session_held_elsewhere"
        );

        // Once it may come back, the operator needn't wait for the next look.
        rig.residence(
            "a",
            Ok(json!({"state":"here", "epoch":4, "agent_id":AGENT})),
        );
        rig.door.set_status(&reference("a"), Value::Null);
        let rebuilt = restore().await;
        assert_eq!(rebuilt["action"], "rebuilt", "{rebuilt}");
        assert!(rig.whole("a"));
        assert!(!rig.f.runner.is_returning(&reference("a")));
    }
}

/// Deleting such a chat here must leave the stream to the computer that writes it. The
/// stream of a chat that only waits is discarded.
#[tokio::test]
async fn a_waiting_chat_can_be_deleted_and_only_our_own_stream_goes() {
    let mut rig = Rig::streaming(&["ours", "theirs"]).await;
    rig.lose(&["ours", "theirs"]);
    let theirs = json!({"place":"another_computer", "inUse":false});
    rig.door.set_status(&reference("theirs"), theirs);
    rig.door
        .refuse_next("session.read", "unavailable", Value::Null);
    let worker = rig.worker();
    assert!(rig.work(&worker).await.is_some());
    assert!(!rig.file("ours").exists() && !rig.file("theirs").exists());
    // They are released, but their end waits for the harness.
    rig.f.host.retirement_reader_ready.store(false, SeqCst);
    for name in ["ours", "theirs"] {
        rig.f
            .call(&binding(name), "session.release", json!({}))
            .await
            .unwrap();
    }
    rig.f.clock.fetch_add(REST, SeqCst);
    assert_eq!(rig.work(&worker).await, None);
    assert!(!rig.file("ours").exists() && !rig.file("theirs").exists());
    let owed = || crate::agent_streams::discard::owed(&rig.f.store).unwrap();
    assert!(owed().is_empty());
    rig.f.host.retirement_reader_ready.store(true, SeqCst);
    rig.f.runner.sweep().await;
    assert_eq!(owed(), [reference("ours")].into());
}

/// The person deletes the chat while it is asked whether it may come back. Its messages must not
/// be written after that: nobody would remove them again.
#[tokio::test]
async fn a_chat_that_is_deleted_while_it_is_asked_about_is_not_brought_back() {
    let mut rig = Rig::streaming(&["a"]).await;
    rig.lose(&["a"]);
    let mut worker = rig.worker();
    let runner = rig.f.runner.clone();
    worker.residence = Arc::new(arrival::Slow(move || {
        let runner = runner.clone();
        async move {
            let release = json!({"method":"session.release", "params":{}}).to_string();
            let released = runner.dispatch(&binding("a"), release.as_bytes()).await;
            released.unwrap();
            json!({"state":"not_registered"})
        }
    }));
    assert_eq!(rig.work(&worker).await, None);
    assert!(!rig.file("a").exists());
    assert_eq!(rig.health(&worker).failed, None);
}

/// The disk is full when the chat is deleted. It isn't deleted then, so it still waits, and
/// comes back whole without a restart.
#[tokio::test]
async fn a_waiting_chat_whose_deletion_cannot_be_stored_goes_on_waiting() {
    let mut rig = Rig::streaming(&["a"]).await;
    let before = rig.streams(&["a"]);
    rig.lose(&["a"]);
    let sql = |sql: &str| {
        let ran = rig.f.store.with_conn_fenced(|tx| tx.execute_batch(sql));
        ran.unwrap();
    };
    sql("CREATE TRIGGER full BEFORE UPDATE ON harness_runner_session
         BEGIN SELECT RAISE(FAIL, 'full'); END;");
    let chat = binding("a");
    let released = rig.f.call(&chat, "session.release", json!({})).await;
    released.unwrap_err();
    sql("DROP TRIGGER full");

    let record = rig.f.runner.session(&reference("a")).unwrap().unwrap();
    assert!(record.released.is_none());
    assert!(rig.f.runner.is_returning(&reference("a")));
    assert_eq!(rig.send("a").await.unwrap_err().code, "session_restoring");
    // An empty file, as a host leaves it, isn't the chat.
    std::fs::write(rig.file("a"), "").unwrap();
    let admits = rig.door.calls("session.admit");
    rig.producer(true).settle().await;
    assert_eq!(rig.streams(&["a"]), before);
    assert_eq!(rig.door.calls("session.admit"), admits);
    std::fs::remove_file(rig.file("a")).unwrap();

    assert_eq!(rig.work(&rig.worker()).await, None);
    assert!(rig.whole("a"));
    let declared = rig.f.host.declared.lock().unwrap().clone();
    assert_eq!(declared, [reference("a")], "it was taken in");
}

/// Nobody has said yet who has the first chat, and that the other one is elsewhere was known
/// only until a look that got no answer. Neither may pass for a chat of this computer when it is
/// deleted.
#[tokio::test]
async fn deleting_a_waiting_chat_never_confirms_the_discard_of_its_stream() {
    let names = ["never_asked", "elsewhere_before"];
    let mut rig = Rig::streaming(&names).await;
    rig.lose(&names);
    for name in names {
        let theirs = json!({"place":"another_computer", "inUse":false});
        rig.door.set_status(&reference(name), theirs);
    }
    let worker = rig.worker();
    // The newest chat comes first.
    assert_eq!(worker.step().await.unwrap(), Some(0));
    assert_eq!(rig.row("elsewhere_before").unwrap().state, ELSEWHERE);
    rig.f.clock.fetch_add(REST, SeqCst);
    rig.door
        .refuse_next("session.status", "unavailable", Value::Null);
    assert_eq!(worker.step().await.unwrap(), Some(0));
    assert_eq!(rig.row("elsewhere_before").unwrap().state, WAITING);

    for name in names {
        rig.f
            .call(&binding(name), "session.release", json!({}))
            .await
            .unwrap();
        let record = rig.f.runner.session(&reference(name)).unwrap().unwrap();
        assert!(record.expired_at.is_some(), "{name}");
    }
    assert!(!rig.start(false));
    let store = &rig.f.store;
    assert_eq!(
        crate::agent_streams::discard::owed(store).unwrap(),
        names.map(reference).into(),
        "it is still to be asked"
    );
    assert!(crate::agent_streams::discard::fenced(store)
        .unwrap()
        .is_empty());
    assert_eq!(rig.door.calls("session.discard"), 0);
}

/// An Engram without `session.status` is asked by an empty write. It can't say who has a stream
/// that isn't on this computer, so only an agent's chat comes back then.
#[tokio::test]
async fn an_older_engram_brings_back_only_what_cannot_go_on_elsewhere() {
    let names = ["agent", "here", "unknown", "theirs"];
    let mut rig = Rig::streaming(&names).await;
    rig.change("agent", |record| {
        record.launch.agent = Some(AGENT.into());
        record.retention_policy = None;
    });
    rig.lose(&["agent", "unknown", "theirs"]);
    // This computer still holds the stream of a chat whose own file is gone.
    std::fs::remove_file(rig.file("here")).unwrap();
    assert!(rig.start(true));
    let before = rig.streams(&names);
    let here = json!({"state":"here", "epoch":4, "agent_id":AGENT});
    rig.residence("agent", Ok(here));
    rig.door.forget_status_operation();
    // The first question is about the newest chat.
    rig.door
        .refuse_next("session.admit", "container_handed_off", Value::Null);
    let worker = rig.worker();
    assert_eq!(rig.work(&worker).await, Some(REST));
    for (name, code) in [
        ("theirs", "session_held_elsewhere"),
        ("unknown", "session_restoring"),
    ] {
        assert!(!rig.file(name).exists(), "{name}");
        assert_eq!(rig.send(name).await.unwrap_err().code, code, "{name}");
    }
    let failed = rig.health(&worker).failed.unwrap();
    assert!(failed.contains("backup_outdated"), "{failed}");
    assert!(rig.whole("here") && rig.whole("agent"));
    assert_eq!(rig.streams(&names), before);
}

/// An agent's chat follows its agent. After its computer was lost, the agent still lives
/// there until the person brings it over.
#[tokio::test]
async fn an_agents_chat_waits_until_the_agent_lives_here() {
    let mut rig = Rig::streaming(&["a"]).await;
    rig.change("a", |record| {
        record.launch.agent = Some(AGENT.into());
        record.retention_policy = None;
    });
    rig.lose(&["a"]);
    let worker = rig.worker();
    let away = DoorError::new("unknown_method", "not served");
    for (answer, code) in [
        // The module is away, or doesn't know the question.
        (Err(away), "session_restoring"),
        (
            Ok(json!({"state":"unknown", "agent_id":AGENT})),
            "session_restoring",
        ),
        (
            Ok(json!({"state":"unclaimed", "epoch":3, "agent_id":AGENT})),
            "session_restoring",
        ),
        (
            Ok(json!({"state":"elsewhere", "agent_id":AGENT, "holder_name":"Example"})),
            "session_held_elsewhere",
        ),
    ] {
        rig.residence("a", answer);
        worker.moved.store(true, SeqCst);
        assert!(rig.work(&worker).await.is_some());
        assert!(!rig.file("a").exists());
        assert_eq!(rig.send("a").await.unwrap_err().code, code);
        assert_eq!(rig.health(&worker).failed, None);
    }
    assert_eq!(rig.door.calls("session.status"), 0);
    assert_eq!(rig.agents.asked.lock().unwrap().last().unwrap(), "a");
    // The person brought the agent over. The notice comes before the next look is due.
    let here = json!({"state":"here", "epoch":4, "agent_id":AGENT});
    rig.residence("a", Ok(here));
    worker.moved.store(true, SeqCst);
    assert_eq!(rig.work(&worker).await, None);
    assert!(rig.whole("a"));
}

/// While an agent moves here or comes out of the archive, the move brings the chat's data.
#[tokio::test]
async fn a_chat_that_a_move_restores_is_left_to_it() {
    let mut rig = Rig::streaming(&["a"]).await;
    rig.lose(&["a"]);
    rig.residence("a", Ok(json!({"state":"moving", "agent_id":AGENT})));
    let worker = rig.worker();
    assert_eq!(rig.work(&worker).await, Some(CLAIMED));
    assert_eq!(rig.door.calls("session.read"), 0);
    // The move put the data there; nothing is written over them.
    std::fs::write(rig.file("a"), b"from the move").unwrap();
    rig.f.clock.fetch_add(CLAIMED, SeqCst);
    assert_eq!(rig.work(&worker).await, None);
    assert_eq!(std::fs::read(rig.file("a")).unwrap(), b"from the move");
    assert_eq!(rig.door.calls("session.read"), 0);
    assert!(!rig.f.runner.is_returning(&reference("a")));
}

/// The old computer runs on after its backup was taken into use here. The chat goes on there, so
/// it waits, and says what for.
#[tokio::test]
async fn a_chat_that_the_old_computer_still_uses_waits_and_says_so() {
    let mut rig = Rig::streaming(&["a"]).await;
    rig.lose(&["a"]);
    let used = |used: bool| json!({"place":"free", "inUse":used});
    rig.door.set_status(&reference("a"), used(true));
    let worker = rig.worker();
    assert_eq!(rig.work(&worker).await, Some(CLAIMED));
    let refused = rig.send("a").await.unwrap_err();
    assert_eq!(refused.code, "session_restoring");
    assert!(
        refused.message.contains("still uses this chat"),
        "{}",
        refused.message
    );
    assert_eq!(refused.detail.unwrap()["reason"], "still_used");
    assert_eq!(rig.health(&worker).failed, None);
    assert_eq!(rig.door.calls("session.read"), 0);

    rig.door.set_status(&reference("a"), used(false));
    rig.f.clock.fetch_add(CLAIMED, SeqCst);
    assert_eq!(rig.work(&worker).await, None);
    assert!(rig.whole("a"));
}

/// A chat without an agent doesn't wait for a module that has nothing to say about it.
#[tokio::test]
async fn a_quick_chat_comes_back_without_agents_and_projects() {
    let mut rig = Rig::streaming(&["a"]).await;
    rig.lose(&["a"]);
    rig.residence("a", Err(DoorError::new("unavailable", "no such module")));
    assert_eq!(rig.work(&rig.worker()).await, None);
    assert!(rig.whole("a"));
}

/// This computer's Engram says that the stream is empty although the chat was streamed. A
/// chat rebuilt from that would be an empty one.
#[tokio::test]
async fn an_empty_answer_for_a_streamed_chat_is_refused() {
    let mut rig = Rig::streaming(&["a"]).await;
    rig.lose(&["a"]);
    let real = std::mem::replace(&mut rig.door, Arc::new(StandInDoor::uploading()));
    let status = json!({"place":"free", "inUse":false});
    rig.door.set_status(&reference("a"), status);
    let worker = rig.worker();
    assert_eq!(rig.work(&worker).await, Some(FIRST_PAUSE));
    assert!(!rig.file("a").exists());
    let named = rig.health(&worker).failed.unwrap();
    assert!(
        named.contains(&reference("a")) && named.contains("agent_stream_empty"),
        "{named}"
    );
    rig.door = real;
    rig.f.clock.fetch_add(FIRST_PAUSE, SeqCst);
    assert_eq!(rig.work(&rig.worker()).await, None);
    assert!(rig.whole("a"));
}

/// An agent's chat from before streams were named by their session. The restored store may be
/// older than the replacement of that stream.
#[tokio::test]
async fn a_chat_comes_back_from_its_older_stream_or_from_what_replaced_it() {
    for replaced in [false, true] {
        let mut rig = Rig::streaming(&["a"]).await;
        let session = reference("a");
        // The store knows a complete legacy stream, and an unfinished one by the new name.
        let cursors = |naming| Cursors::for_naming(rig.f.store.clone(), naming).unwrap();
        let named = cursors(ContainerNaming::SessionRef).load(&session);
        let legacy = Cursor {
            container: crate::agent_streams::container_ref(&session),
            ..named.unwrap().unwrap()
        };
        cursors(ContainerNaming::Legacy).create(&legacy).unwrap();
        rig.f
            .store
            .with_conn_fenced(|tx| {
                tx.execute(
                    "UPDATE harness_runner_move_stream SET first_fill_end=NULL",
                    [],
                )
            })
            .unwrap();
        // The cloud holds only one of them.
        let held = if replaced {
            &session
        } else {
            &legacy.container
        };
        let bytes = rig.door.stream(&session).1;
        rig.door = Arc::new(StandInDoor::uploading());
        let door = Door::new(rig.door.clone());
        door.admit(held, 0, &bytes).await.unwrap();
        std::fs::remove_file(rig.file("a")).unwrap();
        rig.door.keep_only_in_cloud(held);
        assert!(rig.start(true));
        assert_eq!(rig.work(&rig.worker()).await, None, "{replaced}");
        assert!(rig.whole("a"), "{replaced}");
    }
}

#[tokio::test]
async fn a_chat_without_a_backup_stays_missing_and_says_so_once() {
    let mut rig = Rig::streaming(&["a"]).await;
    let mut record = rig.f.runner.session(&reference("a")).unwrap().unwrap();
    record.session = "late".into();
    record.content = Some(ContentLocator::Pi {
        file: rig.file("late"),
        session: "native-late".into(),
    });
    rig.put("late", &record);
    assert!(rig.start(true));
    let worker = rig.worker();
    assert_eq!(rig.work(&worker).await, Some(REST));
    let refused = rig.send("late").await.unwrap_err();
    assert_eq!(refused.code, "session_not_backed_up");
    let health = rig.health(&worker);
    assert_eq!(health.failed, None);
    assert_eq!(health.chats["not_backed_up"], json!([reference("late")]));
    // The backup is asked again, once in each rest, and the chat says the same meanwhile.
    let calls = rig.door.all_calls();
    rig.f.clock.fetch_add(REST, SeqCst);
    assert!(rig.work(&worker).await.is_some());
    let asked = rig.door.all_calls();
    assert!(asked > calls, "the backup may hold the chat by now");
    assert!(rig.work(&worker).await.is_some());
    assert_eq!(rig.door.all_calls(), asked);
    assert!(rig.start(false));
    assert_eq!(
        rig.send("late").await.unwrap_err().code,
        "session_not_backed_up"
    );
}

/// An outage is waited out; a chat that can't be rebuilt is named and tried ever more rarely.
#[tokio::test]
async fn an_outage_is_no_failure_and_a_failure_is_named() {
    let mut rig = Rig::streaming(&["a"]).await;
    rig.lose(&["a"]);
    let worker = rig.worker();
    rig.door
        .refuse_next("session.read", "unavailable", Value::Null);
    assert_eq!(rig.work(&worker).await, Some(AWAY));
    assert_eq!(rig.health(&worker).failed, None);
    rig.f.clock.fetch_add(AWAY, SeqCst);
    for pause in [2 * FIRST_PAUSE, 4 * FIRST_PAUSE, 8 * FIRST_PAUSE] {
        rig.door
            .refuse_next("session.read", "record_too_large", Value::Null);
        assert_eq!(rig.work(&worker).await, Some(pause));
        let named = rig.health(&worker).failed.unwrap();
        assert!(named.contains(&reference("a")), "{named}");
        let refused = rig.f.runner.check_returning_for_test(&reference("a"));
        assert_eq!(
            refused.message,
            "This chat couldn't be brought back from the backup yet. CortexKit keeps trying."
        );
        assert_eq!(refused.detail.unwrap()["reason"], "failing");
        // The reason stays on the record, where a restart finds it.
        let row = rig.row("a").unwrap();
        assert_eq!(row.code.as_deref(), Some("record_too_large"));
        rig.f.clock.fetch_add(pause, SeqCst);
    }
    assert_eq!(rig.work(&worker).await, None);
    assert!(rig.whole("a"));
}
