use super::*;
use crate::agent_streams::{
    self,
    door::{Door, FragmentCapability, SpawnIdentity, PAYLOAD_CAP},
    frame, journal,
    producer::Hosts,
    round_trip::{FileHosts, Streaming},
    sources::Source,
};
use crate::runner::stand_in;
use serde_json::{json, Map};
use std::sync::atomic::{AtomicBool, Ordering};

const SESSION: &str = "11223344556677889900aabbccddeeff";
const PART: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const LIFETIME: &str = "inc_one";
const NOTICE: &str = "Some headings may be less exact than in the chat.\n\n";

struct Part {
    head: Head,
    start: u64,
    bytes: Vec<u8>,
    container: String,
    lifetime: String,
    dropped: AtomicBool,
}

#[async_trait::async_trait]
impl Transport for Part {
    fn fragment_capability(&self) -> FragmentCapability {
        FragmentCapability::Provided(SpawnIdentity {
            incarnation: "test".into(),
            spawn: 1,
        })
    }

    async fn call(&self, method: &str, params: Value) -> Result<Value, DoorError> {
        let end = self.start + self.bytes.len() as u64;
        match method {
            "session.fragments" if self.dropped.load(Ordering::SeqCst) => {
                Ok(json!({"nextAfter":null,"rows":[]}))
            }
            "session.fragments" => Ok(json!({"nextAfter": null, "rows": [{
                "sessionRef": self.container, "part": PART, "lifetime": self.lifetime,
                "header": {"v": 1, "harness": self.head.harness, "session": self.head.session_ref},
                "start": self.start, "end": end, "digest": agent_streams::hash::digest_hex(&self.bytes),
                "missing": {"from": end, "to": null}, "readable": true,
                "reason": "unproven_gap", "held_since_ms": 4
            }]})),
            "session.fragment_read" => {
                assert_eq!(params["sessionRef"], self.container);
                assert_eq!(params["part"], PART);
                assert_eq!(params["limit"], PAYLOAD_CAP);
                let from = params["start"].as_u64().unwrap();
                let to = end.min(from + PAYLOAD_CAP as u64);
                Ok(
                    json!({"fromOffset": from, "endOffset": to, "streamEnd": end,
                    "bytes": agent_streams::door::hex(&self.bytes[(from-self.start) as usize..(to-self.start) as usize])}),
                )
            }
            "session.fragment_drop" => {
                assert_eq!(params, json!({"sessionRef":self.container, "part":PART}));
                Ok(json!({"dropped":!self.dropped.swap(true, Ordering::SeqCst)}))
            }
            _ => panic!("unexpected call {method}"),
        }
    }
}

fn head(harness: &str, native: &str, source: Source) -> Head {
    Head {
        session_ref: SESSION.into(),
        harness: harness.into(),
        native: native.into(),
        source,
        project_root: "/test-project".into(),
        last_activity: 0,
    }
}

async fn exported(head: &Head, range: (u64, Vec<u8>), runner: Option<Arc<Runner>>) -> String {
    let data = tempfile::tempdir().unwrap();
    let (start, bytes) = range;
    let transport = Arc::new(Part {
        head: head.clone(),
        start,
        bytes,
        container: head.session_ref.clone(),
        lifetime: LIFETIME.into(),
        dropped: AtomicBool::new(false),
    });
    let FragmentCapability::Provided(engram) = transport.fragment_capability() else {
        unreachable!()
    };
    let part = HeldPart {
        engram: &engram,
        container: SESSION,
        part: PART,
        lifetime: LIFETIME,
    };
    let files = KeptParts::open(data.path(), Door::new(transport))
        .unwrap()
        .with_test_zone(jiff::tz::TimeZone::UTC);
    let finished = save(&files, runner, head.clone(), part, false, None)
        .await
        .unwrap();
    let mut buffer = vec![0; finished.size as usize];
    assert_eq!(
        files
            .read(part, &finished.sha256, 0, &mut buffer)
            .await
            .unwrap(),
        buffer.len()
    );
    assert_eq!(finished.sha256, agent_streams::hash::digest_hex(&buffer));
    String::from_utf8(buffer).unwrap()
}

async fn with_sender(head: &Head, mid: &str) -> stand_in::Fixture {
    let fixture = stand_in::fixture();
    let owner = stand_in::owner();
    fixture
        .call(
            &owner,
            "session.send",
            json!({"prompt":"Unrelated send", "send_id":"unrelated", "model":{"provider":"anthropic","model":"claude-opus-5"}}),
        )
        .await
        .unwrap();
    let mut record = fixture
        .runner
        .session(&owner.session_ref().unwrap())
        .unwrap()
        .unwrap();
    record.harness.clone_from(&head.harness);
    record.incarnation = LIFETIME.into();
    record.launch.session_ref.clone_from(&head.session_ref);
    fixture
        .runner
        .store
        .write(SESSION, |tx| tx.put_session(&record, 1))
        .unwrap();
    fixture
        .store
        .with_conn_fenced(|tx| {
            for (reference, id, sender) in [
                (SESSION, mid, "example-app"),
                (SESSION, "different-message", "wrong-message"),
                ("00112233445566778899aabbccddeeff", mid, "wrong-chat"),
            ] {
                let facts =
                    json!([{"sender": sender, "marks": {}, "notice_maps": false}]).to_string();
                tx.execute(
                    "INSERT INTO harness_runner_imported_display VALUES (?1,'message',?2,?3)",
                    (reference, id, facts),
                )?;
            }
            Ok(())
        })
        .unwrap();
    fixture
}

async fn both_facts(head: &Head, range: (u64, Vec<u8>), mid: &str, expected: &str) {
    assert_eq!(exported(head, range.clone(), None).await, expected);
    let expected = expected
        .replace("## Message —", "## example-app —")
        .replace(NOTICE, "");
    let fixture = with_sender(head, mid).await;
    assert_eq!(
        exported(head, range, Some(fixture.runner.clone())).await,
        expected
    );
}

#[tokio::test]
async fn kept_part_file_pi_active_path_and_checkpoint() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("session.jsonl");
    let head = head(PI, "pi-example", Source::File { path: path.clone() });
    let user = json!({"type":"message","id":"pi-user","parentId":null,
        "timestamp":"2026-01-01T10:00:00Z","message":{"role":"user","content":[
        {"type":"text","text":"Pi question."},{"type":"image","data":"YQ==","mimeType":"image/png"}]}});
    let old = json!({"type":"message","id":"unused","parentId":"pi-user",
        "timestamp":"2026-01-01T10:00:01Z","message":{"role":"user","content":"Old branch."}});
    let answer = json!({"type":"message","id":"pi-answer","parentId":"pi-user",
        "timestamp":"2026-01-01T10:00:02Z","message":{"role":"assistant","stopReason":"stop","content":[
        {"type":"thinking","thinking":"not public"},{"type":"text","text":"Pi answer."}]}});
    let header = json!({"type":"session","version":3,"id":"pi-example","cwd":"/test-project"});
    std::fs::write(&path, format!("{header}\n{user}\n{old}\n{answer}\n")).unwrap();
    let mut stream = Streaming::of_head(head.clone(), Arc::new(FileHosts("1.12.0".into())));
    stream.settle().await;
    let first = stream.door.stream(SESSION);
    assert_eq!(first.0, 0);
    let expected = concat!("# Earlier messages (Pi): 2026-01-01 to 2026-01-01\n\n",
        "## Message — 2026-01-01 10:00:00 UTC\n\nPi question.\n\n[Picture]\n\n",
        "## Assistant — 2026-01-01 10:00:02 UTC\n\nPi answer.\n\n",
        "Some headings may be less exact than in the chat.\n\nMessages are missing after this point.\n");
    both_facts(&head, first, "pi-user", expected).await;
    std::fs::write(&path, format!("{header}\n{user}\n{answer}\n")).unwrap();
    stream.settle().await;
    let checkpoint = stream.door.stream(SESSION);
    assert!(checkpoint.0 > 0);
    assert!(stream.door.checkpoints(SESSION).contains_key(&checkpoint.0));
    both_facts(&head, checkpoint, "pi-user", expected).await;
}

const RECORDED: &str = include_str!("../../claude_code/fixtures/session-2.1.318.jsonl");

#[tokio::test]
async fn kept_part_claude_file_hides_host_image_notes_and_held_continuations() {
    use crate::claude_code::journal::{
        held_continuation::CONTINUATION, host_parts::INTERRUPTED_MARKER, message_hash,
    };

    let data = tempfile::tempdir().unwrap();
    let folder = data.path().join("claude-code/sessions/chat");
    let native = uuid::Uuid::nil();
    let path = crate::claude_code::process::session_file(&folder, Path::new("/work"), native);
    let head = head(
        CLAUDE_CODE,
        &native.to_string(),
        Source::File { path: path.clone() },
    );
    let note = format!("[Image: source: {}/images/1.png]", folder.display());
    let text = |text: &str| json!({"type":"text", "text":text});
    let photo = json!({"role":"user", "content":[text("What is in this photo?"),
        {"type":"image", "source":{"type":"base64", "media_type":"image/png", "data":"YQ=="}},
        text(&note)]});
    let cut = json!({"role":"assistant", "content":[text("one two three")]});
    let next = json!({"role":"user", "content":[text(&format!("{CONTINUATION}\n")),
        text(&format!("{INTERRUPTED_MARKER}\n")), text("And next?")]});
    let rows = [
        json!({"type":"api-request-blob", "hash":message_hash(&photo), "message":photo}),
        json!({"type":"api-request", "id":"r0", "base":null, "keep":0, "tail":[message_hash(&photo)]}),
        json!({"type":"api-request-blob", "hash":message_hash(&cut), "message":cut}),
        json!({"type":"api-request-blob", "hash":message_hash(&next), "message":next}),
        json!({"type":"api-request", "id":"r1", "base":"r0", "keep":1,
            "tail":[message_hash(&cut), message_hash(&next)]}),
    ];
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(
        &path,
        rows.iter()
            .map(|row| format!("{row}\n"))
            .collect::<String>(),
    )
    .unwrap();
    let mut stream = Streaming::of_head(head.clone(), Arc::new(FileHosts("2.1.318".into())));
    stream.settle().await;
    let range = stream.door.stream(SESSION);
    let fixture = with_sender(&head, &message_hash(&photo)).await;
    for (recorded, hides_continuation) in [(Some(1), false), (Some(2), true), (None, true)] {
        let mut record = fixture.runner.session(SESSION).unwrap().unwrap();
        record.launch.host_text_rules = recorded;
        fixture
            .runner
            .store
            .write(SESSION, |tx| tx.put_session(&record, 1))
            .unwrap();
        let markdown = exported(&head, range.clone(), Some(fixture.runner.clone())).await;
        assert!(markdown.contains("What is in this photo?"));
        assert!(markdown.contains("[Picture]"));
        assert!(!markdown.contains(&note));
        assert!(markdown.contains("And next?"));
        assert_eq!(markdown.contains(CONTINUATION), !hides_continuation);
        assert_eq!(markdown.contains(INTERRUPTED_MARKER), !hides_continuation);
    }
}

#[tokio::test]
async fn kept_part_api_saves_a_recorded_claude_code_stream_page_by_page_then_drops_it() {
    use base64::{engine::general_purpose::STANDARD, Engine};
    use cortexkit_role_llm_runner::ops;
    use std::time::Duration;
    use tokio::time::timeout;

    let bound = Duration::from_secs(8);
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("session.jsonl");
    std::fs::write(&path, RECORDED).unwrap();
    let f = stand_in::fixture_for(CLAUDE_CODE);
    let mut binding = stand_in::owner();
    binding.identity.harness = CLAUDE_CODE.into();
    let reference = binding.session_ref().unwrap();
    let native = "7301f099-9c3b-4b76-80af-c0cd2eab8105";
    let mut head = head(CLAUDE_CODE, native, Source::File { path: path.clone() });
    head.session_ref.clone_from(&reference);
    let fixture = &f;
    let route = &binding;
    let call = move |method, params| async move {
        timeout(bound, fixture.call(route, method, params))
            .await
            .unwrap()
    };
    call(
        ops::SESSION_SEND,
        json!({"prompt":"a chat", "send_id":"one"}),
    )
    .await
    .unwrap();
    timeout(bound, f.handover_finished(&reference))
        .await
        .unwrap();
    let mut record = f.runner.session(&reference).unwrap().unwrap();
    record.content = Some(
        crate::runner::store::harness_content::ContentLocator::ClaudeCode {
            file: path,
            session: native.into(),
        },
    );
    f.runner
        .store
        .write(&reference, |tx| tx.put_session(&record, 1))
        .unwrap();

    let mut stream = Streaming::of_head(head.clone(), Arc::new(FileHosts("2.1.318".into())));
    timeout(bound, stream.settle()).await.unwrap();
    let (start, bytes) = stream.door.stream(&reference);
    assert!(!bytes.is_empty());
    let backup = Arc::new(Part {
        head,
        start,
        bytes,
        container: agent_streams::container_ref(&reference),
        lifetime: record.incarnation,
        dropped: AtomicBool::new(false),
    });
    f.runner.start_kept_parts(
        dir.path(),
        Door::new(backup.clone()),
        Box::new(Service(Arc::downgrade(&f.runner))),
    );
    let list = call(ops::SESSION_KEPT_PARTS, json!({})).await.unwrap();
    assert_eq!(
        list,
        json!({"parts":[{"part":PART,"bytes":backup.bytes.len(),"kept_since_ms":4,"readable":true}]})
    );
    let ready = timeout(bound, async {
        loop {
            let reply = call(ops::SESSION_KEPT_PART_FILE, json!({"part":PART}))
                .await
                .unwrap();
            if reply["state"] == "ready" {
                break reply;
            }
            assert_eq!(reply, json!({"state":"preparing","retry_after_ms":1000}));
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let size = ready["size"].as_u64().unwrap() as usize;
    let mut body = Vec::new();
    while body.len() < size {
        let page = call(
            ops::SESSION_KEPT_PART_READ,
            json!({"part":PART,"sha256":ready["sha256"],"offset":body.len(),"length":137}),
        )
        .await
        .unwrap();
        let bytes = STANDARD.decode(page["data"].as_str().unwrap()).unwrap();
        assert!(!bytes.is_empty() && bytes.len() <= 137);
        assert_eq!(page["size"], size);
        body.extend(bytes);
    }
    assert!(body.len() > 137);
    assert_eq!(body.len(), size);
    assert_eq!(ready["sha256"], agent_streams::hash::digest_hex(&body));
    let text = std::str::from_utf8(&body).unwrap();
    assert!(text.contains("Echo said hi."));
    assert!(!text.contains("No response requested."));
    assert!(text.ends_with("Messages are missing after this point.\n"));
    assert_eq!(
        call(ops::SESSION_KEPT_PART_DROP, json!({"part":PART}))
            .await
            .unwrap(),
        json!({"dropped":true})
    );
    assert_eq!(
        call(ops::SESSION_KEPT_PARTS, json!({})).await.unwrap(),
        json!({"parts":[]})
    );
    assert_eq!(
        std::fs::read_dir(dir.path().join("kept-parts"))
            .unwrap()
            .count(),
        0
    );
    f.runner.stop_kept_parts();
}

#[tokio::test]
async fn kept_part_role_describe_names_the_group_and_operations_on_all_four_hosts() {
    let expected = [
        "session.kept_parts",
        "session.kept_part_file",
        "session.kept_part_read",
        "session.kept_part_drop",
    ];
    for harness in [OPENCODE2, PI, CLAUDE_CODE, ANTIGRAVITY] {
        let f = stand_in::fixture_for(harness);
        let dir = tempfile::tempdir().unwrap();
        attach_without_backup(&f.runner, dir.path());
        let mut route = stand_in::owner();
        route.identity.harness = harness.into();
        let answer = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            f.call(&route, "role.describe", json!({})),
        )
        .await
        .unwrap()
        .unwrap();
        cortexkit_role_llm_runner::describe::check_describe(&answer).unwrap();
        assert!(
            answer["capabilities"]
                .as_array()
                .unwrap()
                .contains(&json!("kept_parts")),
            "{harness}"
        );
        let ops: Vec<_> = answer["majors"][0]["ops"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(Value::as_str)
            .filter(|op| op.starts_with("session.kept_part"))
            .collect();
        assert_eq!(ops, expected, "{harness}");
        f.runner.stop_kept_parts();
    }
}

/// Claude Code fills in an answer when a turn begins after a message that got none.
#[tokio::test]
async fn kept_part_file_claude_code_leaves_out_an_answer_that_nobody_gave() {
    const FILLED_IN: &str = "No response requested.";
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("session.jsonl");
    std::fs::write(&path, RECORDED).unwrap();
    let head = head(
        CLAUDE_CODE,
        "7301f099-9c3b-4b76-80af-c0cd2eab8105",
        Source::File { path },
    );
    let mut stream = Streaming::of_head(head.clone(), Arc::new(FileHosts("2.1.318".into())));
    stream.settle().await;
    let text = exported(&head, stream.door.stream(SESSION), None).await;
    assert!(text.contains("Echo said hi."), "{text}");
    assert!(
        RECORDED.contains(FILLED_IN) && !text.contains(FILLED_IN),
        "{text}"
    );
}

#[tokio::test]
async fn kept_part_file_claude_code_uses_the_visible_turn_from_a_full_stream_and_checkpoint() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("session.jsonl");
    let first_turn = RECORDED.lines().take(20).collect::<Vec<_>>().join("\n") + "\n";
    let other_row = json!({"type":"queue-operation","operation":"dequeue"});
    std::fs::write(&path, format!("{first_turn}{other_row}\n")).unwrap();
    let head = head(
        CLAUDE_CODE,
        "7301f099-9c3b-4b76-80af-c0cd2eab8105",
        Source::File { path: path.clone() },
    );
    let mut stream = Streaming::of_head(head.clone(), Arc::new(FileHosts("2.1.318".into())));
    stream.settle().await;
    let initial = stream.door.stream(SESSION);
    assert_eq!(initial.0, 0);
    let mut journal = crate::claude_code::journal::Journal::new(&path);
    journal.refresh().unwrap();
    let history = journal.history(true).unwrap();
    let mid = history.mid(0);
    let expected = concat!("# Earlier messages (Claude Code): 2026-11-06 to 2026-11-06\n\n",
        "## Message — 2026-11-06 00:14:46 UTC\n\n[[script:tt-echo]] call echo please\n\n",
        "## Assistant — 2026-11-06 00:14:46 UTC\n\nCalling echo.\n\nTool: mcp__thalamus__echo\n\n",
        "## Assistant — 2026-11-06 00:14:46 UTC\n\nEcho said hi.\n\n",
        "Some headings may be less exact than in the chat.\n\nMessages are missing after this point.\n");
    both_facts(&head, initial, &mid, expected).await;
    std::fs::write(&path, first_turn).unwrap();
    stream.settle().await;
    let checkpoint = stream.door.stream(SESSION);
    assert!(checkpoint.0 > 0);
    assert!(stream.door.checkpoints(SESSION).contains_key(&checkpoint.0));
    both_facts(&head, checkpoint, &mid, expected).await;
}

#[derive(Default)]
struct TestHosts(Option<Arc<dyn journal::ChatFolders>>);

#[async_trait::async_trait]
impl Hosts for TestHosts {
    async fn session_info(&self, _: &str, native: &str) -> Result<Option<Vec<u8>>, String> {
        Ok(Some(serde_json::to_vec(&json!({"id": native})).unwrap()))
    }

    async fn version(&self, _: &Head) -> Option<String> {
        Some("2.0.0".into())
    }

    fn journals(&self) -> Option<Arc<dyn journal::ChatFolders>> {
        self.0.clone()
    }
}

const OC_SCHEMA: &str = "
    CREATE TABLE session_message(id TEXT PRIMARY KEY, session_id TEXT NOT NULL,
        type TEXT NOT NULL, seq INTEGER NOT NULL, time_created INTEGER NOT NULL,
        time_updated INTEGER NOT NULL, data TEXT NOT NULL);
    CREATE TABLE session_part(message_id TEXT NOT NULL, session_id TEXT NOT NULL,
        ordinal INTEGER NOT NULL, type TEXT NOT NULL, call_id TEXT,
        time_created INTEGER NOT NULL, time_updated INTEGER NOT NULL, data TEXT NOT NULL,
        PRIMARY KEY(message_id, ordinal));
    CREATE TABLE blob_ref(session_id TEXT NOT NULL, message_id TEXT NOT NULL,
        hash TEXT NOT NULL, seq INTEGER NOT NULL, PRIMARY KEY(session_id,message_id,hash));
    CREATE TABLE blob(hash TEXT PRIMARY KEY, mime TEXT NOT NULL, bytes INTEGER NOT NULL,
        width INTEGER, height INTEGER, data BLOB NOT NULL, time_created INTEGER NOT NULL);
    CREATE UNIQUE INDEX session_message_session_seq_idx ON session_message(session_id,seq);";

#[tokio::test]
async fn kept_part_file_opencode2_latest_version_in_order_and_removed_message() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("session.db");
    let database = rusqlite::Connection::open(&path).unwrap();
    database.execute_batch(OC_SCHEMA).unwrap();
    let native = "ses_test";
    let head = head(
        OPENCODE2,
        native,
        Source::Records {
            database: path,
            native: native.into(),
            server: "test-server".into(),
        },
    );
    let put = |mid: &str, kind: &str, seq: i64, data: Value, updated: i64| {
        database
            .execute(
                "INSERT INTO session_message VALUES (?1,?2,?3,?4,0,?5,?6)
            ON CONFLICT(id) DO UPDATE SET data=excluded.data,time_updated=excluded.time_updated",
                (mid, native, kind, seq, updated, data.to_string()),
            )
            .unwrap();
    };
    put(
        "msg_user",
        "user",
        1,
        json!({"text":"Old version.","time":{"created":1767225600000_i64}}),
        1,
    );
    put(
        "msg_removed",
        "user",
        2,
        json!({"text":"Removed row.","time":{"created":1767225601000_i64}}),
        2,
    );
    put(
        "msg_answer",
        "assistant",
        3,
        json!({"content":[{"type":"text","text":"OpenCode answer."}],
        "time":{"created":1767225602000_i64,"completed":1767225602001_i64},"finish":"stop"}),
        3,
    );
    let hosts = Arc::new(TestHosts::default());
    let mut stream = Streaming::of_head(head.clone(), hosts);
    stream.settle().await;
    put(
        "msg_user",
        "user",
        1,
        json!({"text":"Latest version.","time":{"created":1767225600000_i64}}),
        4,
    );
    database
        .execute("DELETE FROM session_message WHERE id='msg_removed'", [])
        .unwrap();
    stream.note(SESSION, agent_streams::Change::Removed);
    stream.settle().await;
    let updated = stream.door.stream(SESSION);
    assert_eq!(updated.0, 0);
    let replay = stream.replay(SESSION);
    assert_eq!(
        replay
            .records
            .iter()
            .map(|(id, _)| id.as_str())
            .collect::<Vec<_>>(),
        ["msg_user", "msg_answer"]
    );
    let expected = concat!("# Earlier messages (OpenCode 2): 2026-01-01 to 2026-01-01\n\n",
        "## Message — 2026-01-01 00:00:00 UTC\n\nLatest version.\n\n",
        "## Assistant — 2026-01-01 00:00:02 UTC\n\nOpenCode answer.\n\n",
        "Some headings may be less exact than in the chat.\n\nMessages are missing after this point.\n");
    // A snapshot carries the same records as the producer's stream, but starts
    // at a declared offset. Test the checkpoint without depending on the producer's pacing.
    let snapshot = json!({
        "info": serde_json::from_slice::<Value>(&replay.info.unwrap()).unwrap(),
        "messages": replay.records.iter().map(|(_, record)| serde_json::from_slice::<Value>(record).unwrap()).collect::<Vec<_>>(),
    });
    let frame = frame::encode(
        frame::Kind::RecordSnapshot,
        &serde_json::to_vec(&snapshot).unwrap(),
    );
    let checkpoint = declared_checkpoint(&updated.1, &frame).await;
    both_facts(&head, updated, "msg_user", expected).await;
    both_facts(&head, checkpoint, "msg_user", expected).await;
}

async fn declared_checkpoint(prefix: &[u8], suffix: &[u8]) -> (u64, Vec<u8>) {
    let start = prefix.len() as u64;
    assert!(start > 0);
    let stand_in = Arc::new(agent_streams::stand_in::StandInDoor::uploading());
    let door = Door::new(stand_in.clone());
    door.admit(SESSION, 0, prefix).await.unwrap();
    door.admit(SESSION, start, suffix).await.unwrap();
    door.checkpoint(SESSION, start, start + suffix.len() as u64)
        .await
        .unwrap();
    door.trim(SESSION, start).await.unwrap();
    let checkpoint = stand_in.stream(SESSION);
    assert_eq!(checkpoint.0, start);
    checkpoint
}

struct JournalHost {
    root: std::path::PathBuf,
    rules: Arc<dyn journal::JournalRules>,
}

#[async_trait::async_trait]
impl journal::ChatFolders for JournalHost {
    fn root(&self) -> &Path {
        &self.root
    }
    fn folder(&self, _: &Path) -> Option<std::path::PathBuf> {
        None
    }
    fn journal(&self, _: &Path, _: &str) -> Result<std::path::PathBuf, String> {
        unreachable!()
    }
    fn file(&self, _: &Path, _: &str, _: &str) -> Option<std::path::PathBuf> {
        None
    }
    fn steps(&self) -> &'static str {
        "steps"
    }
    fn step(&self, _: &str, mid: &str) -> Option<journal::Key> {
        crate::neutral::antigravity::StepNames::plain()
            .index(mid)
            .map(journal::Key::Number)
    }
    fn idle(&self, _: &Path) -> Result<(), String> {
        Ok(())
    }
    fn take_facts(
        &self,
        _: &Path,
        _: &Path,
        _: &str,
        _: &Map<String, Value>,
    ) -> Result<(), String> {
        unreachable!()
    }
    fn source(&self, _: &Path, _: &str, _: &Map<String, Value>) -> Result<Source, String> {
        unreachable!()
    }
    fn rules(&self, _: &Source) -> Result<Arc<dyn journal::JournalRules>, String> {
        Ok(self.rules.clone())
    }
    async fn version(&self) -> Result<Option<String>, String> {
        Ok(Some("1.5.29".into()))
    }
}

#[tokio::test]
async fn kept_part_file_antigravity_uses_embedded_layout_at_zero_and_a_checkpoint() {
    let dir = tempfile::tempdir().unwrap();
    let native: uuid::Uuid = "66666666-6666-4666-8666-666666666666".parse().unwrap();
    let (source, rules) = crate::antigravity::backup::kept_part_test_journal(dir.path(), native);
    let head = head(ANTIGRAVITY, &native.to_string(), source);
    let hosts = Arc::new(TestHosts(Some(Arc::new(JournalHost {
        root: dir.path().to_owned(),
        rules,
    }))));
    let mut stream = Streaming::of_head(head.clone(), hosts);
    stream.settle().await;
    let (start, bytes) = stream.door.stream(SESSION);
    assert_eq!(start, 0);
    let expected = concat!("# Earlier messages (Antigravity): unknown date to unknown date\n\n",
        "## Message — time unknown\n\nANTIGRAVITY_TOOL_CASE\n\n[Picture]\n\n",
        "## Assistant — time unknown\n\nTool: manage_task\n\n",
        "Some headings may be less exact than in the chat.\n\nMessages are missing after this point.\n");
    both_facts(&head, (start, bytes.clone()), "step-0", expected).await;

    // The journal producer doesn't trim its stream. Declare the self-contained run
    // of native frames starting at its session-info frame in a separate test door.
    let info = frame::Decoder::new(0)
        .feed(&bytes)
        .unwrap()
        .into_iter()
        .find(|f| f.kind == frame::Kind::SessionInfo)
        .unwrap()
        .start;
    assert!(info > 0);
    let checkpoint = declared_checkpoint(&bytes[..info as usize], &bytes[info as usize..]).await;
    both_facts(&head, checkpoint, "step-0", expected).await;
}
