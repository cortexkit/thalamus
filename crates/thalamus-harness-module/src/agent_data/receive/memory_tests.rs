use crate::agent_data::receive::folder;
use crate::agent_data::receive::handoff;
use crate::agent_data::receive::host;
use crate::agent_data::receive::stage;
use crate::agent_data::receive::Loaded;
use crate::agent_data::receive::Pending;
use crate::agent_data::receive::*;
use crate::agent_streams::door::Digest;
use crate::agent_streams::{
    cursor::{Position, WINDOW},
    frame::{header, Kind as Frame},
    hash,
};
use crate::runner_snapshot;
use cortexkit_role_agent_data::errors::ErrorBody;
use rusqlite::params;
use rusqlite::Connection;
use serde_json::Value;
use std::fs;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::{
    io::{BufWriter, Read, Seek, SeekFrom, Write},
    process::Command,
};

const CASE: &str = "THALAMUS_RECEIVE_MEMORY_CASE";
const NATIVE: &str = "aa000000-0000-4000-8000-000000000001";
const INFO: &str = r#"{"id":"aa000000-0000-4000-8000-000000000001"}"#;
const FROM: &str = "/source";
const TO: &str = "/receiver/rewritten";
const MSGS: usize = 64;

#[test]
fn move_retains_several_large_runner_states_on_disk() {
    let test =
        "agent_data::receive::memory_tests::move_retains_several_large_runner_states_on_disk";
    if std::env::var(CASE).as_deref() != Ok("retained-state") {
        let output = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", test, "--nocapture"])
            .env(CASE, "retained-state")
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        return;
    }
    let folder = tempfile::tempdir().unwrap();
    let path = folder.path().join("cut");
    let mut cut = fs::File::create(&path).unwrap();
    write_frame(&mut cut, Frame::Header, b"{}");
    let size = 40 * 1024 * 1024;
    cut.write_all(&header(Frame::RunnerState, size)).unwrap();
    let end = cut.stream_position().unwrap() + size;
    cut.set_len(end).unwrap();
    let state = file_hash(&path);
    let digest = Digest {
        floor: 0,
        end: state.len(),
        digest: state.hex(),
        midstate: hash::midstate(&hash::State::default()),
    };
    let before = peak_kib();
    let states: Vec<_> = (0..3)
        .map(|_| stage::replay(&path, &digest, Kind::Pi).unwrap().state)
        .collect();
    let after = peak_kib();
    assert!(
        after <= before + 24 * 1024,
        "retaining three states raised the peak from {before} to {after} KiB"
    );
    assert!(states.iter().all(|state| state.len() == size));
}

#[test]
fn receive_peak_is_bounded_and_preserves_native_bytes_and_cursors() {
    if let Ok(case) = std::env::var(CASE) {
        let (mode, count) = case.split_once(':').unwrap();
        let (kind, snapshot) = match mode {
            "pi-appends" => (Kind::Pi, false),
            "pi-snapshot" => (Kind::Pi, true),
            "claude-appends" => (Kind::ClaudeCode, false),
            "opencode-puts" => (Kind::OpenCode, false),
            "opencode-snapshot" => (Kind::OpenCode, true),
            _ => panic!("unknown case: {mode}"),
        };
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(check_round_trip(kind, snapshot, count.parse().unwrap()));
        println!("\nreceive_peak_kib={}", peak_kib());
        return;
    }

    // A fresh subprocess for each measurement excludes the other tests' allocator
    // and high-water marks. Both sizes use the same read pages and individual records.
    for mode in [
        "pi-appends",
        "pi-snapshot",
        "opencode-puts",
        "opencode-snapshot",
        "claude-appends",
    ] {
        // This test's own name, from where the file is included (the crate name dropped).
        let name = format!(
            "{}::receive_peak_is_bounded_and_preserves_native_bytes_and_cursors",
            module_path!().split_once("::").unwrap().1
        );
        let measure = |count| {
            let output = Command::new(std::env::current_exe().unwrap())
                .args(["--exact", name.as_str(), "--nocapture"])
                .env(CASE, format!("{mode}:{count}"))
                .output()
                .unwrap();
            let out = String::from_utf8_lossy(&output.stdout);
            assert!(
                output.status.success(),
                "{mode}/{count}: {out}\n{}",
                String::from_utf8_lossy(&output.stderr)
            );
            let peak = |prefix| {
                out.lines()
                    .find_map(|line| line.strip_prefix(prefix))
                    .expect("the child measured its peak")
                    .parse::<u64>()
                    .unwrap()
            };
            peak("receive_peak_kib=")
        };
        let (mut small, large) = (measure(10_000), measure(100_000));
        // One process alone can end up far below what the same work takes at other times.
        for _ in 0..3 {
            if large <= small + 12 * 1024 {
                break;
            }
            small = small.max(measure(10_000));
        }
        println!("{mode}: 10,000 rows {small} KiB; 100,000 rows {large} KiB");
        // libc/SQLite and scheduling vary slightly between processes. The added
        // 90,000 records exceed this margin many times over if held in memory.
        assert!(
            large <= small + 12 * 1024,
            "{mode}: peak rose from {small} to {large} KiB"
        );
    }
}

fn peak_kib() -> u64 {
    let status = fs::read_to_string("/proc/self/status").unwrap();
    status
        .lines()
        .find_map(|line| line.strip_prefix("VmHWM:"))
        .and_then(|value| value.split_whitespace().next())
        .unwrap()
        .parse()
        .unwrap()
}

fn write_frame(out: &mut impl Write, kind: Frame, payload: &[u8]) {
    out.write_all(&header(kind, payload.len() as u64)).unwrap();
    out.write_all(payload).unwrap();
}

fn pi_header(folder: &str) -> String {
    format!("{{\"type\":\"session\", \"version\":3, \"id\":\"{NATIVE}\", \"cwd\":\"{folder}\"}}\n")
}

fn row(kind: Kind, i: usize, text: &str) -> String {
    match kind {
        Kind::Pi => {
            let parent = if i == 0 {
                "null".into()
            } else {
                format!("\"m{:06}\"", i - 1)
            };
            format!("{{\"type\":\"message\",\"id\":\"m{i:06}\",\"parentId\":{parent},\"message\":{{\"content\":\"{text}\"}}}}\n")
        }
        Kind::ClaudeCode => {
            let row = if i == 0 {
                serde_json::json!({"type":"assistant", "sessionId":NATIVE,
                    "message":{"id":"msg_memory_fixture","role":"assistant","content":text}})
            } else {
                let message = serde_json::json!({"role":"user","content":format!("{text}-{i}")});
                let hash = crate::claude_code::journal::message_hash(&message);
                serde_json::json!({"type":"api-request-blob","sessionId":NATIVE,"hash":hash,"message":message})
            };
            format!("{row}\n")
        }
        Kind::Antigravity => unreachable!("its chats have tests of their own"),
        Kind::OpenCode => format!(
            "{{\"id\":\"m{i:06}\",\"type\":\"assistant\",\"input\":{{\"z\":\"{text}\",\"a\":0}}}}"
        ),
    }
}

fn generate_cut(
    path: &Path,
    expected: &Path,
    kind: Kind,
    snapshot: bool,
    count: usize,
    text: &str,
) -> Digest {
    let mut out = BufWriter::new(fs::File::create(path).unwrap());
    let mut native = BufWriter::new(fs::File::create(expected).unwrap());
    write_frame(&mut out, Frame::Header, b"{}");
    let is_oc = kind == Kind::OpenCode;
    let snapshot_start = format!("{{\"info\":{INFO},\"messages\":[");
    match kind {
        Kind::Pi => {
            native.write_all(pi_header(TO).as_bytes()).unwrap();
            if snapshot {
                write_frame(&mut out, Frame::FileAppend, b"obsolete bytes");
                let len = pi_header(FROM).len()
                    + row(kind, 0, text).len()
                    + (count - 1) * row(kind, 1, text).len();
                out.write_all(&header(Frame::FileSnapshot, len as u64))
                    .unwrap();
                out.write_all(pi_header(FROM).as_bytes()).unwrap();
            } else {
                write_frame(&mut out, Frame::FileAppend, pi_header(FROM).as_bytes());
            }
        }
        Kind::OpenCode => {
            native.write_all(snapshot_start.as_bytes()).unwrap();
            if snapshot {
                write_frame(&mut out, Frame::RecordPut, br#"{"id":"obsolete"}"#);
                let len = snapshot_start.len() + count * row(kind, 0, text).len() + count + 1;
                out.write_all(&header(Frame::RecordSnapshot, len as u64))
                    .unwrap();
                out.write_all(snapshot_start.as_bytes()).unwrap();
            } else {
                write_frame(&mut out, Frame::SessionInfo, INFO.as_bytes());
            }
        }
        Kind::ClaudeCode => {}
        Kind::Antigravity => unreachable!("its chats have tests of their own"),
    }
    for i in 0..count {
        let row = row(kind, i, text);
        if is_oc && i != 0 {
            native.write_all(b",").unwrap();
            if snapshot {
                out.write_all(b",").unwrap();
            }
        }
        native.write_all(row.as_bytes()).unwrap();
        if snapshot {
            out.write_all(row.as_bytes()).unwrap();
        } else {
            write_frame(
                &mut out,
                if is_oc {
                    Frame::RecordPut
                } else {
                    Frame::FileAppend
                },
                row.as_bytes(),
            );
        }
    }
    if is_oc {
        write!(&mut native, "],\"location\":{{\"directory\":\"{TO}\"}}}}").unwrap();
        if snapshot {
            out.write_all(b"]}").unwrap();
        }
    }
    write_frame(&mut out, Frame::RunnerState, b"last runner state");
    out.flush().unwrap();
    native.flush().unwrap();
    let state = file_hash(path);
    Digest {
        floor: 0,
        end: state.len(),
        digest: state.hex(),
        midstate: hash::midstate(&hash::State::default()),
    }
}

fn file_hash(path: &Path) -> hash::State {
    let mut file = fs::File::open(path).unwrap();
    let mut buffer = vec![0; 64 * 1024];
    let mut state = hash::State::default();
    loop {
        let len = file.read(&mut buffer).unwrap();
        if len == 0 {
            return state;
        }
        state.update(&buffer[..len]);
    }
}

fn same_bytes(mut actual: fs::File, expected: &Path) {
    let mut expected = fs::File::open(expected).unwrap();
    let len = expected.metadata().unwrap().len();
    assert_eq!(actual.metadata().unwrap().len(), len);
    let mut actual_buf = vec![0; 64 * 1024];
    let mut expected_buf = vec![0; actual_buf.len()];
    let mut left = len;
    while left != 0 {
        let take = left.min(actual_buf.len() as u64) as usize;
        actual.read_exact(&mut actual_buf[..take]).unwrap();
        expected.read_exact(&mut expected_buf[..take]).unwrap();
        assert!(
            actual_buf[..take] == expected_buf[..take],
            "different native bytes at or after {}",
            len - left
        );
        left -= take as u64;
    }
}

async fn check_round_trip(kind: Kind, snapshot: bool, count: usize) {
    let temp = tempfile::tempdir().unwrap();
    let cut = temp.path().join("cut");
    let expected = temp.path().join("expected");
    let text = "z".repeat(if kind == Kind::ClaudeCode { 64 } else { 1_024 });
    let digest = generate_cut(&cut, &expected, kind, snapshot, count, &text);
    let stream = stage::replay(&cut, &digest, kind).unwrap();
    assert_eq!(stream.state.state_bytes().unwrap(), b"last runner state");
    let source = runner_snapshot::Source {
        agent_id: "agent".into(),
        harness: kind.harness().into(),
        host_version: "version".into(),
    };
    let mut loaded = Loaded {
        native: NATIVE.into(),
        source,
        stream,
        format: "unused".into(),
        newest: match kind {
            Kind::Pi => Some("m000000".into()),
            Kind::ClaudeCode => Some("msg_memory_fixture".into()),
            Kind::OpenCode | Kind::Antigravity => None,
        },
        needs_part: None,
    };
    if kind == Kind::Pi {
        loaded.rewrite_pi(TO, None).unwrap();
    }
    let pending = Pending {
        kind,
        native: NATIVE.into(),
        version: "version".into(),
        agent: "agent".into(),
        folder: folder::Folder {
            project: "project".into(),
            path: TO.into(),
        },
        pi_header: None,
        digest,
        closed: None,
        downloaded_reopen: false,
        pi_paths: None,
        billing_cut: None,
        closed_chat: None,
        previous: None,
    };
    let native_path = temp.path().join("host");
    let server = Arc::new(PagedServer {
        expected: expected.clone(),
        count,
        text,
        database: native_path.clone(),
    });
    let target = if kind == Kind::OpenCode {
        server.create_database();
        host::Target::OpenCode(server.as_ref(), NATIVE)
    } else {
        assert_eq!(journal::native(kind, loaded.journal()).unwrap(), NATIVE);
        host::Target::File(
            native_path.clone(),
            Arc::new(crate::journal_hosts::FixtureHost {
                kind,
                root: PathBuf::new(),
                version: Ok(String::new()),
            }),
        )
    };
    target
        .rebuild(&loaded, &pending, false, || Ok(()))
        .await
        .unwrap();
    target.verify(&loaded, &pending).await.unwrap();
    let seed = handoff::prepare(
        "head",
        &pending,
        &loaded,
        &target,
        &PagedHost(server.clone()),
    )
    .await
    .unwrap();
    let mut db = Connection::open(temp.path().join("cursor.sqlite")).unwrap();
    db.execute_batch(include_str!(
        "../../../../thalamus-harness-runner/src/agent_streams/session_ref.sql"
    ))
    .unwrap();
    let tx = db.transaction().unwrap();
    seed.write(&tx).unwrap();
    tx.commit().unwrap();

    let expected_position = if kind == Kind::OpenCode {
        let info = serde_json::to_vec(&server.info()).unwrap();
        let Position::Records {
            blobs,
            since_snapshot,
            ..
        } = Position::records()
        else {
            unreachable!()
        };
        assert_eq!(
            db.query_row(
                "SELECT count(*) FROM harness_runner_move_stream_id",
                [],
                |row| row.get::<_, i64>(0)
            )
            .unwrap(),
            count as i64
        );
        Position::Records {
            seq: count as i64,
            time_updated: 10 + count as i64,
            count: count as u64,
            info: Some(hash::digest_hex(&info)),
            since_snapshot,
            blobs,
        }
    } else {
        same_bytes(fs::File::open(&native_path).unwrap(), &expected);
        let prefix = file_hash(&expected);
        let offset = prefix.len();
        let mut file = fs::File::open(&expected).unwrap();
        let mut tail = vec![0; offset.min(WINDOW) as usize];
        file.seek(SeekFrom::Start(offset.saturating_sub(WINDOW)))
            .unwrap();
        file.read_exact(&mut tail).unwrap();
        Position::File {
            offset,
            prefix: hash::save(&prefix),
            window: hash::digest_hex(&tail),
        }
    };
    let (end, cloud, through, state, position, rewind) = db.query_row(
        "SELECT stream_end, cloud_end, first_fill_end, hash_state, position, unconfirmed FROM harness_runner_move_stream WHERE session_ref='head'",
        [], |row| Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?, row.get::<_, i64>(2)?,
            row.get::<_, String>(3)?, row.get::<_, String>(4)?, row.get::<_, String>(5)?)),
    ).unwrap();
    assert_eq!([end, cloud, through], [pending.digest.end as i64; 3]);
    assert_eq!(state, hash::save(&file_hash(&cut)));
    assert_eq!(
        serde_json::from_str::<Position>(&position).unwrap(),
        expected_position
    );
    assert_eq!(
        serde_json::from_str::<Value>(&rewind).unwrap(),
        serde_json::json!([{
            "end": end, "hash": state, "position": expected_position,
        }])
    );
}

struct PagedServer {
    expected: PathBuf,
    count: usize,
    text: String,
    database: PathBuf,
}

impl PagedServer {
    fn create_database(&self) {
        let mut db = Connection::open(&self.database).unwrap();
        db.execute_batch(
            "CREATE TABLE session_message (session_id TEXT, id TEXT,
            type TEXT, seq INTEGER, time_updated INTEGER, data TEXT);",
        )
        .unwrap();
        let tx = db.transaction().unwrap();
        {
            let mut add = tx
                .prepare("INSERT INTO session_message VALUES (?1,?2,'assistant',?3,?4,?5)")
                .unwrap();
            let data = format!("{{\"input\":{{\"z\":\"{}\",\"a\":0}}}}", self.text);
            for i in 0..self.count {
                let seq = i as i64 + 1;
                add.execute(params![NATIVE, format!("m{i:06}"), seq, seq + 10, data])
                    .unwrap();
            }
        }
        tx.commit().unwrap();
    }

    fn info(&self) -> Value {
        serde_json::json!({"id": NATIVE, "location": {"directory": TO}})
    }
}

/// The receiving host around a [`PagedServer`]. (`Host` belongs to the runner crate, so
/// it can't be implemented for `Arc<PagedServer>` directly.)
struct PagedHost(Arc<PagedServer>);

#[async_trait::async_trait]
impl Host for PagedHost {
    async fn connect(&self) -> Result<host::Connected, ErrorBody> {
        Ok(host::Connected::OpenCode(self.0.clone()))
    }

    fn stream_database(&self) -> Option<PathBuf> {
        Some(self.0.database.clone())
    }
}

#[async_trait::async_trait]
impl host::Server for PagedServer {
    async fn version(&self) -> Result<String, ErrorBody> {
        Ok("version".into())
    }

    async fn session_info(&self, native: &str) -> Result<Option<Value>, ErrorBody> {
        assert_eq!(native, NATIVE);
        Ok(Some(self.info()))
    }

    async fn import(&self, file: fs::File, len: u64) -> Result<Value, ErrorBody> {
        assert_eq!(file.metadata().unwrap().len(), len);
        same_bytes(file, &self.expected);
        Ok(self.info())
    }

    async fn remove(&self, _: &str) -> Result<(), ErrorBody> {
        unreachable!("no closed copy in this fixture")
    }

    async fn messages(
        &self,
        _: &str,
        cursor: Option<&str>,
    ) -> Result<(Vec<Box<serde_json::value::RawValue>>, Option<String>), ErrorBody> {
        let start = cursor.map_or(0, |cursor| cursor.parse::<usize>().unwrap());
        let end = (start + MSGS).min(self.count);
        let page = (start..end)
            .map(|i| {
                serde_json::value::RawValue::from_string(row(Kind::OpenCode, i, &self.text))
                    .unwrap()
            })
            .collect();
        Ok((page, (end != self.count).then(|| end.to_string())))
    }
}
