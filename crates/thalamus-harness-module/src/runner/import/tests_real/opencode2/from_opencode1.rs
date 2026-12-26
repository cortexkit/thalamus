//! Chats taken straight from a store that only OpenCode 1 has opened, compared with what
//! OpenCode 2 makes of the whole store when a person opens it.

use super::converted::{
    assert_image_positions, bin, converted_rows, numbered, untag, write_v1, CONTINUATION,
};
use super::*;
use crate::runner::{
    import::install::copy_for_test,
    move_hosts::{Conversion, Stop},
};
use rusqlite::{types::Value as Sql, Connection};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

const TEST: &str = "runner::import::tests_real::opencode2::from_opencode1::real_opencode2_imports_open_code_1_directly";
const LONG: &str = "runner::import::tests_real::opencode2::from_opencode1::real_opencode2_imports_a_long_open_code_1_chat";
const API_CHAT: &str = "ses_made_through_the_newer_api";

pub(super) fn copy_store(from: &Path, to: &Path) {
    fs::create_dir_all(to).unwrap();
    for file in ["opencode.db", "opencode.db-wal", "opencode.db-shm"] {
        if from.join(file).exists() || file == "opencode.db" {
            fs::copy(from.join(file), to.join(file)).unwrap();
        }
    }
}

/// The database and its log. The shared-memory file holds only readers' marks, and an
/// OpenCode that is asked for its version puts folders of its own beside them.
pub(super) fn digests(store: &Path) -> Vec<(String, String)> {
    let mut files: Vec<_> = fs::read_dir(store)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.is_file() && !path.to_str().unwrap().ends_with("-shm"))
        .map(|path| {
            let digest = format!("{:x}", Sha256::digest(fs::read(&path).unwrap()));
            (
                path.file_name().unwrap().to_str().unwrap().to_owned(),
                digest,
            )
        })
        .collect();
    files.sort();
    files
}

/// Every row that OpenCode 2 keeps of the chat, with its columns' names.
fn rows_of(store: &Path, chat: &str) -> BTreeMap<&'static str, Vec<Vec<(String, Sql)>>> {
    let conn = Connection::open(store).unwrap();
    [
        ("session_v2", "WHERE id=?1"),
        ("session_message", "WHERE session_id=?1 ORDER BY seq"),
        (
            "session_part",
            "WHERE session_id=?1 ORDER BY message_id, ordinal",
        ),
        ("event_sequence", "WHERE aggregate_id=?1"),
        (
            "project",
            "WHERE id=(SELECT project_id FROM session_v2 WHERE id=?1)",
        ),
    ]
    .into_iter()
    .map(|(table, filter)| {
        let mut query = conn
            .prepare(&format!("SELECT * FROM {table} {filter}"))
            .unwrap();
        let names: Vec<String> = query.column_names().map(str::to_owned).collect();
        let rows = query
            .query_map([chat], |row| {
                names
                    .iter()
                    .enumerate()
                    .map(|(at, name)| Ok((name.clone(), row.get(at)?)))
                    .collect()
            })
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap();
        (table, rows)
    })
    .collect()
}

/// Leave out when the chat's project was made and last used, but only if the converter made it:
/// a chat whose folder was in no project of OpenCode 1 gets one, with the time of the
/// conversion, and as last used the time of the first chat that needed it. A project that the
/// store had before is compared whole.
fn without_conversion_times(
    mut rows: BTreeMap<&'static str, Vec<Vec<(String, Sql)>>>,
    source: &Path,
) -> BTreeMap<&'static str, Vec<Vec<(String, Sql)>>> {
    let source = Connection::open(source).unwrap();
    for project in rows.get_mut("project").unwrap() {
        let id = &project.iter().find(|(name, _)| name == "id").unwrap().1;
        let had: bool = source
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM project WHERE id=?1)",
                [id],
                |row| row.get(0),
            )
            .unwrap();
        if !had {
            project.retain(|(name, _)| {
                !["time_created", "time_updated", "time_active"].contains(&name.as_str())
            });
        }
    }
    rows
}

pub(super) fn converted(store: &Path) -> bool {
    Connection::open(store)
        .and_then(|conn| {
            conn.query_row(
                "SELECT value FROM kv WHERE key='migration.v1-v2'",
                [],
                |row| row.get::<_, String>(0),
            )
        })
        .is_ok_and(|value| value.contains("completed"))
}

/// OpenCode 1.18 and later keep such a chat in `session_message` alone.
fn add_api_chat(conn: &Connection, like: &str) {
    conn.execute_batch(&format!(
        "CREATE TEMP TABLE api AS SELECT * FROM session WHERE id='{like}';
         UPDATE api SET id='{API_CHAT}', title='Through the API';
         INSERT INTO session SELECT * FROM api;
         INSERT INTO event_sequence (aggregate_id, seq) VALUES ('{API_CHAT}', 5);"
    ))
    .unwrap();
    for (seq, kind, data) in [
        (
            0,
            "user",
            json!({"text":"Asked through the API","time":{"created":1_790_000_000_000_u64}}),
        ),
        (
            1,
            "assistant",
            json!({"agent":"build","model":{"id":"probe","providerID":"probe"},
            "content":[{"type":"text","text":"Answered."}],"finish":"stop",
            "time":{"created":1_790_000_000_001_u64,"completed":1_790_000_000_002_u64}}),
        ),
    ] {
        conn.execute(
            "INSERT INTO session_message (id, session_id, type, seq, time_created, time_updated, data)
             VALUES (?1, ?2, ?3, ?4, 1790000000000, 1790000000000, ?5)",
            rusqlite::params![format!("msg_api_{seq}"), API_CHAT, kind, seq, data.to_string()],
        )
        .unwrap();
    }
}

fn assert_nothing_staged(state: &Path) {
    let staging = state.join("imports/staging");
    let left: Vec<_> = fs::read_dir(&staging)
        .into_iter()
        .flatten()
        .map(|entry| entry.unwrap().path())
        .collect();
    assert!(left.is_empty(), "{left:?}");
}

async fn scenario(source: &Path, writer: &Path, version: &str, target: &Path) {
    let rig = Rig::new(target.to_owned());
    let root = rig.root.path();
    let folder = root.join("project");
    let written = root.join("writer");
    fs::create_dir(&folder).unwrap();
    fs::create_dir(&written).unwrap();
    let native = write_v1(writer, version, &written, &folder);
    let mut chats = vec![native.clone(), write_v1(writer, version, &written, &folder)];
    let conn = Connection::open(written.join("opencode/opencode.db")).unwrap();
    if version != "1.2.21" {
        add_api_chat(&conn, &native);
        chats.push(API_CHAT.into());
    }
    let count: usize = conn
        .query_row(
            "SELECT count(*) FROM message WHERE session_id=?1",
            [&native],
            |row| row.get::<_, i64>(0),
        )
        .unwrap() as usize;
    drop(conn);
    let store = source.join("opencode");
    copy_store(&written.join("opencode"), &store);
    let before = digests(&store);

    // What the person would get from opening OpenCode 2 on the store.
    let whole = root.join("whole");
    copy_store(&store, &whole.join("opencode"));
    let server = SourceServer::start(target, &whole, &folder, false, &rig.config.providers).await;
    let whole = whole.join("opencode/opencode.db");
    tokio::time::timeout(Duration::from_secs(30), async {
        while !converted(&whole) {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("OpenCode 2 did not convert the whole store");
    drop(server);

    let (runner, running) = rig.open().await;
    for (at, chat) in chats.iter().enumerate() {
        let work = root.join(format!("alone-{at}"));
        fs::create_dir(&work).unwrap();
        let database = work.join("copy.db");
        copy_for_test(&store.join("opencode.db"), chat, &database).unwrap();
        let (_keep, stop) = Stop::new();
        let alone = running
            .host()
            .convert(Conversion {
                folder: work,
                database,
                stop,
                limit: Duration::from_secs(60),
            })
            .await
            .unwrap();
        let rows = rows_of(&alone, chat);
        assert!(rows["session_message"].len() >= 2 && rows["project"].len() == 1);
        let written = written.join("opencode/opencode.db");
        assert_eq!(
            without_conversion_times(rows, &written),
            without_conversion_times(rows_of(&whole, chat), &written),
            "{version}: {chat}"
        );
        let others: i64 = Connection::open(&alone)
            .unwrap()
            .query_row(
                "SELECT count(*) FROM session_v2 WHERE id<>?1",
                [chat],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(others, 0);
    }

    let messages = converted_rows(&whole, &native, version, true);
    let rows = numbered(&messages);
    let (chat, list) = Chat::install_with(
        &runner,
        &folder,
        "opencode2",
        &native,
        &rows,
        count,
        |source| {
            assert_eq!(source["writer_version"], version);
            assert_eq!(source["title"], "Converted fixture");
        },
    )
    .await;
    assert_eq!(chat.highest, 54);
    assert_image_positions(&list, &messages);
    let client = running.host().running_client().await.unwrap();
    let (landed, _) = client.messages(&native, "asc", None, 50).await.unwrap();
    assert_eq!(landed, messages, "every converted message was imported");
    drop(client);
    chat.start(&runner, &rig.mc, 0, None).await;
    let hosted = chat.turn(&runner, &rig.model, CONTINUATION).await;
    assert!(
        hosted.contains("PLAIN_PRE") && hosted.contains("PAIR_POST"),
        "{hosted}"
    );
    assert_tag(&hosted, CONTINUATION, 55);
    let mut hosted: Value = serde_json::from_str(&hosted).unwrap();
    untag(&mut hosted);
    assert_nothing_staged(rig.root.path());
    assert_eq!(digests(&store), before, "the person's store was written");
    running.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Linux OpenCode 1.19.6, 1.18.35 and 1.2.21 writers, OpenCode 2.6.7 and the holder image"]
async fn real_opencode2_imports_open_code_1_directly() {
    let Some(source) = isolated(TEST, "XDG_DATA_HOME") else {
        return;
    };
    let target = bin("THALAMUS_OPENCODE2_BIN");
    for (variable, version) in [
        ("THALAMUS_OPENCODE1_BIN", "1.19.6"),
        ("THALAMUS_OPENCODE1_18_BIN", "1.18.35"),
        ("THALAMUS_OPENCODE1_2_BIN", "1.2.21"),
    ] {
        scenario(&source, &bin(variable), version, &target).await;
        fs::remove_dir_all(source.join("opencode")).unwrap();
    }
}

/// The most memory that a process has held, in kilobytes.
fn peak(pid: &str) -> Option<u64> {
    let status = fs::read_to_string(format!("/proc/{pid}/status")).ok()?;
    let line = status
        .lines()
        .find_map(|line| line.strip_prefix("VmHWM:"))?;
    line.trim().split(' ').next()?.parse().ok()
}

/// 30,000 messages with a tool's output each, about 100 MB.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs a Linux OpenCode 1.19.6 writer, OpenCode 2.6.7 and the holder image"]
async fn real_opencode2_imports_a_long_open_code_1_chat() {
    let Some(source) = isolated(LONG, "XDG_DATA_HOME") else {
        return;
    };
    let rig = Rig::new(bin("THALAMUS_OPENCODE2_BIN"));
    let folder = rig.root.path().join("project");
    let written = rig.root.path().join("writer");
    fs::create_dir(&folder).unwrap();
    fs::create_dir(&written).unwrap();
    let native = write_v1(&bin("THALAMUS_OPENCODE1_BIN"), "1.19.6", &written, &folder);
    let store = source.join("opencode");
    copy_store(&written.join("opencode"), &store);
    let conn = Connection::open(store.join("opencode.db")).unwrap();
    let output = "lorem ipsum dolor sit amet ".repeat(120);
    conn.execute_batch("BEGIN; DELETE FROM part; DELETE FROM message;")
        .unwrap();
    for turn in 0..15_000_i64 {
        let at = 1_790_000_000_000 + turn * 10;
        let (user, reply) = (format!("msg_{turn:06}a"), format!("msg_{turn:06}b"));
        for (id, at, data) in [
            (
                &user,
                at,
                json!({"role":"user","time":{"created":at},"agent":"build",
                "model":{"providerID":"probe","modelID":"probe"}}),
            ),
            (
                &reply,
                at + 5,
                json!({"role":"assistant","time":{"created":at + 5,"completed":at + 6},
                "parentID":user,"modelID":"probe","providerID":"probe","mode":"build","agent":"build",
                "path":{"cwd":"/work","root":"/work"},"cost":0,"finish":"stop",
                "tokens":{"input":1,"output":1,"reasoning":0,"cache":{"read":0,"write":0}}}),
            ),
        ] {
            conn.execute(
                "INSERT INTO message (id, session_id, time_created, time_updated, data) VALUES (?1,?2,?3,?3,?4)",
                rusqlite::params![id, native, at, data.to_string()],
            )
            .unwrap();
        }
        for (at, (message, data)) in [
            (
                &user,
                json!({"type":"text","text":format!("Prompt {turn}")}),
            ),
            (
                &reply,
                json!({"type":"tool","callID":format!("call_{turn}"),"tool":"bash","state":{
                "status":"completed","input":{"command":"ls"},"output":output,"title":"ls",
                "metadata":{},"time":{"start":at + 5,"end":at + 6}}}),
            ),
            (
                &reply,
                json!({"type":"text","text":format!("Answer {turn}")}),
            ),
        ]
        .into_iter()
        .enumerate()
        {
            conn.execute(
                "INSERT INTO part (id, message_id, session_id, time_created, time_updated, data) VALUES (?1,?2,?3,1,1,?4)",
                rusqlite::params![format!("prt_{turn:06}{at}"), message, native, data.to_string()],
            )
            .unwrap();
        }
    }
    conn.execute_batch("COMMIT").unwrap();
    drop(conn);
    let before = digests(&store);
    let size = fs::metadata(store.join("opencode.db")).unwrap().len();

    let (runner, running) = rig.open().await;
    let own_before = peak("self").unwrap();
    let (converter, own_copying) = (Arc::new(AtomicU64::new(0)), Arc::new(AtomicU64::new(0)));
    let done = Arc::new(AtomicBool::new(false));
    let watch = std::thread::spawn({
        let (converter, own, done) = (converter.clone(), own_copying.clone(), done.clone());
        move || {
            while !done.load(Ordering::SeqCst) {
                for entry in fs::read_dir("/proc").unwrap().flatten() {
                    let pid = entry.file_name();
                    let pid = pid.to_str().unwrap_or_default();
                    // Only the converter works in the preparation's folder.
                    let there = fs::read_link(entry.path().join("cwd"))
                        .is_ok_and(|cwd| cwd.to_string_lossy().contains("imports/staging"));
                    if there {
                        converter.fetch_max(peak(pid).unwrap_or(0), Ordering::SeqCst);
                        own.store(peak("self").unwrap(), Ordering::SeqCst);
                    }
                }
                std::thread::sleep(Duration::from_millis(20));
            }
        }
    });
    let started = std::time::Instant::now();
    let mut progress = Vec::new();
    let mut first_answer = None;
    let params = json!({"request_key":"long","import_id":"long","tag_floor":FLOOR,
        "source":{"harness":"opencode2","session":native}});
    let prepared = loop {
        let answer = management(&runner, "prefrontal-core", app::PREPARE, params.clone()).await;
        first_answer.get_or_insert(started.elapsed());
        if answer["state"] != "running" {
            break answer;
        }
        progress.push(answer["progress"].clone());
        assert!(started.elapsed() < Duration::from_secs(300), "{answer}");
        tokio::time::sleep(Duration::from_millis(500)).await;
    };
    let took = started.elapsed();
    done.store(true, Ordering::SeqCst);
    watch.join().unwrap();
    assert!(prepared["prepared"]["prepare_id"].is_string(), "{prepared}");
    println!(
        "30,000 messages, {} MB: ready after {:.1} s, first answer after {:.1} s, converter at most {} MB, \
         this process at most {} MB before, {} MB while converting and {} MB at the end; progress {progress:?}",
        size / 1_000_000,
        took.as_secs_f64(),
        first_answer.unwrap().as_secs_f64(),
        converter.load(Ordering::SeqCst) / 1000,
        own_before / 1000,
        own_copying.load(Ordering::SeqCst) / 1000,
        peak("self").unwrap() / 1000,
    );
    assert!(first_answer.unwrap() < Duration::from_secs(10));
    // The copy goes row by row, so it doesn't bring the chat into memory.
    let grown = own_copying.load(Ordering::SeqCst) - own_before;
    assert!(grown < 50_000, "the copy grew this process by {grown} kB");
    assert_eq!(digests(&store), before);
    running.shutdown().await;
}
