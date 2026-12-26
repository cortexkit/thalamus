//! Preparation of chats that are read from OpenCode 1's tables. A stand-in converts the
//! copy, so these tests cover everything around OpenCode: the copy's life, the calls while a
//! conversion runs, the line, and every way a conversion can end.

use super::*;
use crate::runner::import::{
    app,
    install::{prepared, running::UNASKED},
};
use rusqlite::OptionalExtension;
use tokio::sync::watch;

#[path = "../../../../thalamus-harness-runner/src/runner/import/opencode1_store.rs"]
pub(crate) mod store;

const CHAT: &str = "ses_one";
const OTHER: &str = "ses_two";

/// Stands in for OpenCode 2 as a converter.
#[derive(Default)]
pub(crate) struct Converter {
    /// Conversions that have started wait while this is set.
    pub(crate) hold: watch::Sender<bool>,
    /// The chats of each copy, in the order in which they came.
    pub(crate) seen: Mutex<Vec<Vec<String>>>,
    pub(crate) running: watch::Sender<usize>,
    most: AtomicUsize,
    /// What the next conversion ends with instead.
    pub(crate) fails: Mutex<Option<NotConverted>>,
    /// The converted store lacks the chat.
    drops: AtomicBool,
}

impl Converter {
    pub(crate) async fn convert(&self, conversion: Conversion) -> Result<PathBuf, NotConverted> {
        let source = Connection::open(&conversion.database).unwrap();
        let chats = source
            .prepare("SELECT id FROM session")
            .unwrap()
            .query_map([], |row| row.get(0))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap();
        self.seen.lock().unwrap().push(chats);
        self.running.send_modify(|running| *running += 1);
        self.most
            .fetch_max(*self.running.borrow(), Ordering::SeqCst);
        let mut hold = self.hold.subscribe();
        let stopped = tokio::select! {
            _ = hold.wait_for(|hold| !hold) => false,
            () = conversion.stop.wait() => true,
        };
        self.running.send_modify(|running| *running -= 1);
        if stopped {
            return Err(NotConverted::Stopped);
        }
        if let Some(why) = self.fails.lock().unwrap().take() {
            return Err(why);
        }
        let converted = conversion.folder.join("converted.db");
        rewrite(&source, &converted);
        if self.drops.load(Ordering::SeqCst) {
            let conn = Connection::open(&converted).unwrap();
            conn.execute("DELETE FROM session_v2", []).unwrap();
        }
        Ok(converted)
    }

    pub(crate) async fn started(&self) {
        let mut running = self.running.subscribe();
        running.wait_for(|running| *running > 0).await.unwrap();
    }

    pub(crate) async fn idle(&self) {
        let mut running = self.running.subscribe();
        running.wait_for(|running| *running == 0).await.unwrap();
    }
}

/// The chat of `source` in OpenCode 2's tables, as its converter would write a chat of text.
/// OpenCode 1's own tables stay beside them.
fn rewrite(source: &Connection, to: &Path) {
    let conn = opencode_source(to);
    let (id, title, version): (String, String, String) = source
        .query_row("SELECT id, title, version FROM session", [], |row| {
            Ok((row.get(0)?, row.get(1)?, row.get(2)?))
        })
        .unwrap();
    conn.execute(
        "UPDATE session_v2 SET id=?1, title=?2, version=?3",
        params![id, title, version],
    )
    .unwrap();
    let mut messages = source
        .prepare(
            // The answer with a summary is taken for the summary of what it answers. When it
            // isn't completed, neither of the two is stored.
            "SELECT m.id, json_extract(m.data,'$.role'), m.time_created,
                (SELECT json_extract(p.data,'$.text') FROM part p
                 WHERE p.message_id=COALESCE(s.id, m.id) AND json_extract(p.data,'$.type')='text'),
                s.id IS NOT NULL
             FROM message m LEFT JOIN message s ON json_extract(s.data,'$.parentID')=m.id
                AND json_extract(s.data,'$.summary')=1
             WHERE json_extract(m.data,'$.summary') IS NOT 1
                AND (s.id IS NULL OR json_extract(s.data,'$.time.completed') IS NOT NULL)
             ORDER BY m.time_created, m.id",
        )
        .unwrap();
    let mut messages = messages.query([]).unwrap();
    let mut seq = 0;
    while let Some(row) = messages.next().unwrap() {
        let (id, role, at, text): (String, String, i64, Option<String>) = (
            row.get(0).unwrap(),
            row.get(1).unwrap(),
            row.get(2).unwrap(),
            row.get(3).unwrap(),
        );
        let compaction: bool = row.get(4).unwrap();
        let role = if compaction { "compaction" } else { &role };
        let data = if compaction {
            json!({"status": "completed", "reason": "auto", "summary": text,
                   "time": {"created": at}})
        } else if role == "user" {
            json!({"text": text, "time": {"created": at}})
        } else {
            json!({"agent": "build", "model": {"providerID": "fixture", "id": "model"},
                   "content": [{"type": "text", "text": text}], "finish": "stop",
                   "time": {"created": at, "completed": at + 1}})
        };
        conn.execute(
            "INSERT INTO session_message(id,session_id,type,seq,time_created,time_updated,data)
             VALUES (?1,(SELECT id FROM session_v2),?2,?3,?4,?4,?5)",
            params![id, role, seq, at, data.to_string()],
        )
        .unwrap();
        seq += 1;
    }
    let source = source.path().unwrap();
    conn.execute("ATTACH DATABASE ?1 AS old", [source]).unwrap();
    conn.execute_batch(
        "CREATE TABLE message AS SELECT * FROM old.message;
         CREATE TABLE part AS SELECT * FROM old.part;
         DETACH DATABASE old",
    )
    .unwrap();
}

fn prepare_of(native: &str) -> Prepare {
    serde_json::from_value(json!({"request_key": format!("prepare-{native}"),
        "import_id": "test-import", "source": {"harness": "opencode2", "session": native},
        "tag_floor": 41}))
    .unwrap()
}

impl Rig {
    /// With two chats of two turns each, in a store of OpenCode 1.
    fn opencode_1() -> Self {
        let rig = Self::new();
        let conn = store::create(&rig.location, store::SCHEMA_1_19);
        for chat in [CHAT, OTHER] {
            store::chat(&conn, chat, "Title", "1.19.6", 1);
            store::turns(&conn, chat, 2);
        }
        rig
    }

    fn converter(&self) -> &prepare_opencode1_tests::Converter {
        &self.hosts.converter
    }

    fn hold(&self, hold: bool) {
        self.converter().hold.send_replace(hold);
    }

    async fn ask(&self, native: &str) -> Reply {
        prepared::serve_from(
            &self.f.runner,
            prepare_of(native),
            Some(self.location.clone()),
            self.hosts.clone(),
            || {},
        )
        .await
    }

    async fn running(&self, native: &str) -> Value {
        let answer = self.ask(native).await.unwrap();
        assert_eq!(answer["state"], "running", "{answer}");
        assert_eq!(answer["retry_after_ms"], 2_000);
        answer
    }

    async fn ready(&self, native: &str) -> String {
        let answer = self.ask(native).await.unwrap();
        let id = answer["prepared"]["prepare_id"].as_str();
        id.unwrap_or_else(|| panic!("{answer}")).to_owned()
    }

    async fn discard_by(&self, params: Value) -> Reply {
        let body = json!({"method": app::DISCARD, "params": params});
        let request = app::decode(&serde_json::to_vec(&body).unwrap())?;
        app::serve(&self.f.runner, request, false).await
    }

    fn staged(&self, native: &str) -> PathBuf {
        let id = prepare_id(&request_digest(&prepare_of(native)).unwrap());
        self.root().join("imports/staging").join(id)
    }

    fn recorded_state(&self, native: &str) -> Option<String> {
        self.f
            .store
            .with_read(|conn| {
                conn.query_row(
                    "SELECT state FROM thalamus_import_preparation WHERE session=?1",
                    [native],
                    |row| row.get(0),
                )
                .optional()
            })
            .unwrap()
    }

    /// Nothing runs for the chat and nothing of it is left.
    fn assert_no_trace(&self, native: &str) {
        assert_eq!(*self.converter().running.borrow(), 0);
        assert!(!self.staged(native).exists(), "its staging is left");
        assert_eq!(self.recorded_state(native), None);
    }

    /// Wait for work that ends by itself.
    async fn until_no_trace(&self, native: &str) {
        for _ in 0..500 {
            if !self.staged(native).exists() && self.recorded_state(native).is_none() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        self.assert_no_trace(native);
    }
}

#[tokio::test(start_paused = true)]
async fn an_opencode_1_chat_is_answered_running_until_it_is_ready_and_then_installs() {
    let rig = Rig::opencode_1();
    let source = fs::read(&rig.location).unwrap();
    rig.hold(true);
    let answer = rig.running(CHAT).await;
    assert_eq!(answer["progress"], json!({"done": 4, "total": 4}));
    assert_eq!(rig.running(CHAT).await, answer);
    // The store can be written meanwhile, and so can other chats be prepared.
    rig.f.runner.store.write("", |_| Ok(())).unwrap();

    // Another request for the chat, and one with the same key for something else.
    let mut request = serde_json::to_value(prepare_of(CHAT)).unwrap();
    request["request_key"] = json!("another");
    let request = serde_json::from_value(request).unwrap();
    let other = prepared::serve_from(
        &rig.f.runner,
        request,
        Some(rig.location.clone()),
        rig.hosts.clone(),
        || {},
    );
    assert_eq!(other.await.unwrap_err().code, "busy");
    let mut request = serde_json::to_value(prepare_of(CHAT)).unwrap();
    request["tag_floor"] = json!(42);
    let request = json!({"method": app::PREPARE, "params": request});
    let request = app::decode(&serde_json::to_vec(&request).unwrap()).unwrap();
    let conflict = app::serve(&rig.f.runner, request, false).await.unwrap_err();
    assert_eq!(conflict.code, "request_key_conflict");

    rig.hold(false);
    let id = rig.ready(CHAT).await;
    assert_eq!(rig.ready(CHAT).await, id, "a repeat gets the same answer");
    assert_eq!(*rig.converter().seen.lock().unwrap(), [[CHAT]]);
    let mut files: Vec<_> = fs::read_dir(rig.staged(CHAT))
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect();
    files.sort();
    assert_eq!(files, ["entries.json", "image", "list.json", "ranges.json"]);
    assert_eq!(fs::read(&rig.location).unwrap(), source);

    let mut install = request_of_install(CHAT);
    install.prepare_id = Some(id);
    rig.serve(install).await.unwrap();
    let posted: Value = serde_json::from_str(&rig.hosts.posted.lock().unwrap()[0]).unwrap();
    let ids: Vec<_> = posted["messages"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| &row["id"])
        .collect();
    assert_eq!(
        ids,
        [
            "msg_ses_one_000000_a",
            "msg_ses_one_000000_b",
            "msg_ses_one_000001_a",
            "msg_ses_one_000001_b"
        ]
    );
}

fn request_of_install(native: &str) -> Install {
    super::request("opencode2", native, "install")
}

#[tokio::test(start_paused = true)]
async fn import_install_opencode1_reimports_the_same_converted_messages() {
    let mut rig = Rig::opencode_1();
    let mut first_call = request_of_install(CHAT);
    first_call.prepare_id = Some(rig.ready(CHAT).await);
    let first = rig
        .serve(serde_json::from_value(serde_json::to_value(&first_call).unwrap()).unwrap())
        .await
        .unwrap();
    assert_eq!(rig.brought().len(), 4);
    rig.assert_opencode_reimport(CHAT, &first_call, first).await;
}

#[tokio::test(start_paused = true)]
async fn a_second_conversion_waits_in_line() {
    let rig = Rig::opencode_1();
    rig.hold(true);
    rig.running(CHAT).await;
    let waiting = rig.running(OTHER).await;
    assert!(waiting.get("progress").is_none(), "{waiting}");
    assert_eq!(rig.converter().seen.lock().unwrap().len(), 1);
    // Whoever waits can be given up without a trace too.
    let params = json!({"request_key": format!("prepare-{OTHER}")});
    let gone = rig.discard_by(params).await.unwrap();
    assert_eq!(gone, json!({"discarded": true}));
    assert!(!rig.staged(OTHER).exists());

    rig.running(OTHER).await;
    rig.hold(false);
    rig.ready(CHAT).await;
    rig.ready(OTHER).await;
    assert_eq!(*rig.converter().seen.lock().unwrap(), [[CHAT], [OTHER]]);
    assert_eq!(rig.converter().most.load(Ordering::SeqCst), 1);
}

#[tokio::test(start_paused = true)]
async fn a_conversion_that_nobody_asks_about_stops_and_the_next_call_starts_anew() {
    let rig = Rig::opencode_1();
    rig.hold(true);
    rig.running(CHAT).await;
    for _ in 0..3 {
        tokio::time::sleep(UNASKED - Duration::from_secs(1)).await;
        rig.running(CHAT).await;
    }
    assert_eq!(rig.converter().seen.lock().unwrap().len(), 1);
    tokio::time::sleep(UNASKED + Duration::from_secs(1)).await;
    rig.until_no_trace(CHAT).await;

    rig.running(CHAT).await;
    assert_eq!(rig.converter().seen.lock().unwrap().len(), 2);
    rig.hold(false);
    rig.ready(CHAT).await;
}

/// As when the caller's route closes, or it cancels the call.
#[tokio::test(start_paused = true)]
async fn a_conversion_outlives_the_call_that_started_it() {
    let rig = Rig::opencode_1();
    rig.hold(true);
    tokio::select! {
        answer = rig.ask(CHAT) => panic!("{answer:?}"),
        () = rig.converter().started() => {}
    }
    rig.running(CHAT).await;
    rig.hold(false);
    rig.ready(CHAT).await;
    assert_eq!(rig.converter().seen.lock().unwrap().len(), 1);
}

#[tokio::test(start_paused = true)]
async fn discarding_a_running_conversion_by_its_request_leaves_nothing() {
    let rig = Rig::opencode_1();
    let key = || json!({"request_key": format!("prepare-{CHAT}")});
    rig.hold(true);
    rig.running(CHAT).await;
    let copy = rig.staged(CHAT).join("convert");
    assert!(copy.exists());
    assert_eq!(rig.discard_by(key()).await, Ok(json!({"discarded": true})));
    rig.assert_no_trace(CHAT);
    assert_eq!(rig.discard_by(key()).await, Ok(json!({"discarded": true})));

    rig.running(CHAT).await;
    rig.hold(false);
    let id = rig.ready(CHAT).await;
    // The conversion may end before the caller's discard arrives.
    assert_eq!(rig.discard_by(key()).await, Ok(json!({"discarded": true})));
    assert!(!rig.staged(CHAT).exists());
    for (params, field) in [
        (json!({}), "prepare_id"),
        (json!({"request_key": ""}), "request_key"),
        (json!({"request_key": null}), "params"),
        (
            json!({"request_key": "key", "prepare_id": id}),
            "request_key",
        ),
    ] {
        assert_eq!(rig.discard_by(params).await, Err(Refusal::invalid(field)));
    }
}

#[tokio::test(start_paused = true)]
async fn a_restart_during_a_conversion_leaves_nothing_and_the_next_call_starts_anew() {
    let mut rig = Rig::opencode_1();
    rig.hold(true);
    rig.running(CHAT).await;
    rig.f.runner.stop_import_conversions();
    rig.converter().idle().await;
    rig.until_no_trace(CHAT).await;

    // A crash leaves the copy and the record of the preparation.
    let digest = request_digest(&prepare_of(CHAT)).unwrap();
    let crashed = |rig: &Rig| {
        let copy = rig.staged(CHAT).join("convert");
        fs::create_dir_all(&copy).unwrap();
        fs::write(copy.join("copy.db"), "half a copy").unwrap();
        rig.f
            .store
            .with_conn_fenced(|tx| {
                tx.execute(
                    "INSERT OR REPLACE INTO thalamus_import_preparation (prepare_id, request_key,
                        request_digest, import_id, harness, session, tag_floor, state)
                     VALUES (?1,?2,?3,'test-import','opencode2',?4,41,'preparing')",
                    params![prepare_id(&digest), format!("prepare-{CHAT}"), digest, CHAT],
                )
            })
            .unwrap();
    };
    crashed(&rig);
    rig.restart();
    assert_eq!(rig.f.runner.clean_import_preparations().await, 1);
    assert!(!rig.staged(CHAT).exists());

    crashed(&rig);
    rig.restart();
    rig.hold(false);
    rig.ready(CHAT).await;
    assert!(!rig.staged(CHAT).join("convert").exists());
}

#[tokio::test(start_paused = true)]
async fn a_chat_that_can_not_be_converted_refuses_only_itself_and_can_be_tried_again() {
    let rig = Rig::opencode_1();
    for (why, code, message) in [
        (
            NotConverted::Failed("why".into()),
            "conversion_failed",
            "This chat couldn't be converted from OpenCode 1. The chat in OpenCode 1 is unchanged.",
        ),
        (
            NotConverted::TimedOut,
            "conversion_timed_out",
            "OpenCode didn't finish converting this chat within 15 minutes. \
             The chat in OpenCode 1 is unchanged.",
        ),
        (
            NotConverted::Refused(host_unavailable("OpenCode can't start")),
            "host_unavailable",
            "OpenCode can't start",
        ),
    ] {
        *rig.converter().fails.lock().unwrap() = Some(why);
        let refusal = rig.ask(CHAT).await.unwrap_err();
        assert_eq!(
            (refusal.code.as_str(), refusal.message.as_str()),
            (code, message)
        );
        rig.assert_no_trace(CHAT);
    }
    rig.ready(OTHER).await;
    rig.ready(CHAT).await;
}

/// The refusal isn't in the store, and the conversion can end while nobody waits.
#[tokio::test(start_paused = true)]
async fn a_refusal_between_two_calls_reaches_the_next_one() {
    let rig = Rig::opencode_1();
    rig.hold(true);
    rig.running(CHAT).await;
    *rig.converter().fails.lock().unwrap() = Some(NotConverted::TimedOut);
    rig.hold(false);
    rig.until_no_trace(CHAT).await;
    let refusal = rig.ask(CHAT).await.unwrap_err();
    assert_eq!(refusal.code, "conversion_timed_out");
    rig.ready(CHAT).await;
}

/// OpenCode says that it converted everything, and the chat isn't there.
#[tokio::test(start_paused = true)]
async fn a_chat_that_the_converter_left_out_is_refused() {
    let rig = Rig::opencode_1();
    rig.converter().drops.store(true, Ordering::SeqCst);
    let refusal = rig.ask(CHAT).await.unwrap_err();
    assert_eq!(refusal.code, "conversion_failed");
    rig.assert_no_trace(CHAT);
}

impl Rig {
    /// With one chat of three turns in OpenCode 1. Its first and its last prompt have the marker
    /// of the Magic Context plugin, and OpenCode itself compacted the chat in between.
    fn marked_prompts() -> (Self, Connection) {
        let rig = Self::new();
        let conn = store::create(&rig.location, store::SCHEMA_1_19);
        store::chat(&conn, CHAT, "", "1.19.6", 1);
        store::turns(&conn, CHAT, 3);
        store::compact(&conn, CHAT, MARKED[0], 102, store::PLUGIN_SUMMARY);
        store::message(&conn, CHAT, "msg_own", "user", 117);
        store::compact(&conn, CHAT, "msg_own", 118, "The person asked twice.");
        store::compact(&conn, CHAT, MARKED[1], 122, store::PLUGIN_SUMMARY);
        (rig, conn)
    }

    /// Open the store with OpenCode 2, as a person can do before the import.
    fn convert_store(&self, conn: Connection) {
        let converted = self.root().join("converted.db");
        rewrite(&conn, &converted);
        drop(conn);
        for end in ["-wal", "-shm"] {
            let _ = fs::remove_file(format!("{}{end}", self.location.display()));
        }
        fs::rename(converted, &self.location).unwrap();
    }

    fn listed(&self) -> Value {
        let page = serde_json::to_value(list(&self.location, None, None, 5)).unwrap();
        assert_eq!(page["source"]["state"], "ok", "{page}");
        page["sessions"][0].clone()
    }
}

const MARKED: [&str; 2] = ["msg_ses_one_000000_a", "msg_ses_one_000002_a"];

/// The chat list, the prepared chat and the installed one name the same messages, whether the
/// person had opened OpenCode 2 on the store or not.
#[tokio::test(start_paused = true)]
async fn prompts_that_a_plugin_had_marked_are_the_persons_again_everywhere() {
    let lost: [&[&str]; 4] = [&[], &MARKED[..1], &MARKED[1..], &MARKED];
    for (converted, lost) in [false, true]
        .into_iter()
        .flat_map(|on| lost.map(|lost| (on, lost)))
    {
        let (rig, conn) = Rig::marked_prompts();
        // OpenCode 2 stores nothing at all of these.
        for id in lost {
            store::uncompleted(&conn, id);
        }
        if converted {
            rig.convert_store(conn);
        }
        let listed = rig.listed();
        assert_eq!(listed["title"], "user 0 of ses_one", "{converted} {lost:?}");

        let id = rig.ready(CHAT).await;
        let mut install = request_of_install(CHAT);
        install.prepare_id = Some(id);
        let dest = rig.dest(&install);
        rig.serve(install).await.unwrap();
        let posted: Value = serde_json::from_str(&rig.hosts.posted.lock().unwrap()[0]).unwrap();
        let posted = posted["messages"].as_array().unwrap();
        let rows: Vec<_> = posted
            .iter()
            .map(|row| (row["id"].as_str().unwrap(), row["type"].as_str().unwrap()))
            .collect();
        assert_eq!(
            rows,
            [
                (MARKED[0], "user"),
                ("msg_ses_one_000000_b", "assistant"),
                ("msg_ses_one_000001_a", "user"),
                ("msg_ses_one_000001_b", "assistant"),
                ("msg_own", "compaction"),
                (MARKED[1], "user"),
                ("msg_ses_one_000002_b", "assistant"),
            ],
            "{converted} {lost:?}"
        );
        assert_eq!(
            posted[0],
            json!({"id": MARKED[0], "type": "user", "text": "user 0 of ses_one",
                   "time": {"created": 100}})
        );
        assert_eq!(posted[4]["summary"], "The person asked twice.");

        let list: Value = serde_json::from_slice(&fs::read(dest.list()).unwrap()).unwrap();
        let messages = list["messages"].as_array().unwrap();
        let entries: Vec<_> = rows.iter().filter(|(id, _)| *id != "msg_own").collect();
        assert_eq!(messages.len(), entries.len());
        for (at, (message, (id, _))) in messages.iter().zip(entries).enumerate() {
            assert_eq!(message["mid"], *id);
            assert_eq!(message["entry"], at + 1);
            // The caller's numbers go up to 41.
            assert_eq!(message["numbers"], json!([{"part": 0, "number": 42 + at}]));
        }
        if converted {
            // The list doesn't look for the ones without a row.
            assert_eq!(listed["message_count"], messages.len() - lost.len());
        }
    }
}

/// The words of such a prompt come from a table that nothing else of the chat is read from.
#[tokio::test(start_paused = true)]
async fn a_marked_prompt_that_changes_while_it_is_read_refuses_the_preparation() {
    for change in [
        "UPDATE part SET time_updated=1000 WHERE message_id='msg_ses_one_000000_a'",
        "UPDATE message SET time_updated=1000 WHERE id='msg_ses_one_000000_a'",
        "DELETE FROM part WHERE message_id='msg_ses_one_000000_a'",
        // This one has no row in OpenCode 2's table.
        "UPDATE part SET data=json_set(data,'$.text','Other') WHERE message_id='msg_ses_one_000002_a'",
        "DELETE FROM message WHERE id='msg_ses_one_000002_a'",
    ] {
        let (rig, conn) = Rig::marked_prompts();
        store::uncompleted(&conn, MARKED[1]);
        rig.convert_store(conn);
        let location = rig.location.clone();
        let refusal = rig
            .serve_prepared_check(CHAT, "changed", move || {
                let changed = Connection::open(location).unwrap().execute(change, []);
                assert!(changed.unwrap() > 0);
            })
            .await
            .unwrap_err();
        assert_eq!(refusal.code, "source_changed", "{change}");
    }
}

/// OpenCode 2's own store never had OpenCode 1's tables.
#[tokio::test(start_paused = true)]
async fn a_store_without_the_old_tables_keeps_its_compactions() {
    for table in ["message", "part"] {
        let (rig, conn) = Rig::marked_prompts();
        rig.convert_store(conn);
        Connection::open(&rig.location)
            .unwrap()
            .execute(&format!("DROP TABLE {table}"), [])
            .unwrap();
        let listed = rig.listed();
        assert_eq!(listed["message_count"], 4);
        assert_eq!(listed["title"], "user 1 of ses_one");
        rig.serve_prepared(CHAT, "own").await.unwrap();
        let posted: Value = serde_json::from_str(&rig.hosts.posted.lock().unwrap()[0]).unwrap();
        assert_eq!(posted["messages"][0]["type"], "compaction");
        assert_eq!(posted["messages"][0]["summary"], store::PLUGIN_SUMMARY);
    }
}

const NEW: &str = "ses_new";

impl Rig {
    /// The store of [`Self::opencode_1`] after the person opened OpenCode 2 once, went on with
    /// one chat in OpenCode 1 and started another there.
    fn went_back_to_1() -> (Self, Connection) {
        let rig = Self::opencode_1();
        let conn = Connection::open(&rig.location).unwrap();
        store::open_opencode_2(&conn);
        store::go_on(&conn, CHAT, 20_000);
        store::chat(&conn, NEW, "Title", "1.19.6", 20_000);
        store::turns(&conn, NEW, 1);
        (rig, conn)
    }

    /// The ids of the messages that the last install brought.
    fn brought(&self) -> Vec<String> {
        let posted = self.hosts.posted.lock().unwrap();
        let posted: Value = serde_json::from_str(posted.last().unwrap()).unwrap();
        let rows = posted["messages"].as_array().unwrap().iter();
        rows.map(|row| row["id"].as_str().unwrap().to_owned())
            .collect()
    }

    async fn install_prepared(&self, native: &str) -> Reply {
        let mut install = request_of_install(native);
        install.prepare_id = Some(self.ready(native).await);
        self.serve(install).await
    }
}

/// One store has chats of every kind, and each is read from where its newest state is.
#[tokio::test(start_paused = true)]
async fn each_chat_of_a_converted_store_comes_with_its_newest_state() {
    let turn =
        |chat: &str, turn: usize| ["a", "b"].map(|end| format!("msg_{chat}_{turn:06}_{end}"));
    for (native, by_converter, messages) in [
        (
            CHAT,
            true,
            [
                turn(CHAT, 0),
                turn(CHAT, 1),
                [20_000, 20_005].map(|at| format!("msg_{CHAT}_later_{at}")),
            ]
            .concat(),
        ),
        (NEW, true, turn(NEW, 0).to_vec()),
        (OTHER, false, [turn(OTHER, 0), turn(OTHER, 1)].concat()),
    ] {
        let (rig, _conn) = Rig::went_back_to_1();
        rig.install_prepared(native).await.unwrap();
        assert_eq!(rig.brought(), messages);
        let seen = rig.converter().seen.lock().unwrap().clone();
        let expected: &[[&str; 1]] = if by_converter { &[[native]] } else { &[] };
        assert_eq!(seen, expected, "{native}");
    }
}

/// The chat has one id in both programs, so it is one chat, whichever state it came with.
#[tokio::test(start_paused = true)]
async fn a_chat_that_came_from_one_program_does_not_come_again_from_the_other() {
    let (rig, conn) = Rig::went_back_to_1();
    rig.install_prepared(CHAT).await.unwrap();
    let again = |key: &str| {
        let mut request = serde_json::to_value(prepare_of(CHAT)).unwrap();
        request["request_key"] = json!(key);
        rig.serve_prepare(serde_json::from_value(request).unwrap(), || {})
    };
    assert_eq!(again("from 1").await.unwrap_err().code, "already_installed");
    store::go_on_in_2(&conn, CHAT, 30_000);
    let page = serde_json::to_value(list(&rig.location, None, None, 5)).unwrap();
    assert_eq!(page["sessions"][0]["session"], CHAT);
    assert!(page["sessions"][0].get("read_from").is_none(), "{page}");
    assert_eq!(again("from 2").await.unwrap_err().code, "already_installed");
}

/// OpenCode 2's tables don't change by it, so its state alone would look sound.
#[tokio::test(start_paused = true)]
async fn a_chat_that_goes_on_in_opencode_1_while_it_is_read_is_prepared_again_from_there() {
    let (rig, conn) = Rig::went_back_to_1();
    let refusal = rig
        .serve_prepare(prepare_of(OTHER), move || {
            store::go_on(&conn, OTHER, 21_000);
        })
        .await
        .unwrap_err();
    assert_eq!(refusal.code, "source_changed");
    rig.assert_no_trace(OTHER);
    rig.install_prepared(OTHER).await.unwrap();
    assert_eq!(rig.brought().len(), 6);
}
