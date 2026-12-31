//! Record disposable data for the service's whole-computer Linux restore trial.

use super::round_tests::{answer_in, copy_database, handed, send_to};
use super::tests::{retention_ack, snapshot};
use crate::runner::host::{CLAUDE_CODE, OPENCODE2, PI};
use crate::runner::stand_in::{self, Fixture};
use crate::runner::store::entries::{EntryInput, SourceCheckpoint};
use crate::runner::store::harness_content::ContentLocator;
use crate::runner::{Binding, RunRecord, SendRecord, SessionRecord};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::fs;
use std::io::Write;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::Ordering::SeqCst;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use subc_protocol::{Flags, Frame, FrameType};
use subc_transport::connection_file::{self, ConnectionInfo, Endpoint};
use subc_transport::{authenticate_server, read_frame, write_frame};

const WHEN: u64 = 1_798_286_400_000;
const JUNIPER: &str = "agent_aaaaaaaaaaaa0001";
const LETTERS: &str = "qs_aaaaaaaaaaaa0001";
const WILLOW: &str = "agent_bbbbbbbbbbbb0001";
const NOTES: &str = "qs_bbbbbbbbbbbb0001";
const WILLOW_WAITING: &str = "Add a note about the weekend.";
const SERVICE_RUN: &str = "rr_aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const BACKUP_RUN: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";

fn binding(harness: &str, id: &str) -> Binding {
    let mut binding = stand_in::owner();
    binding.identity = subc_protocol::BindIdentity::new(harness, id);
    let stamp = binding.stamp.as_mut().unwrap();
    stamp.scope_ref = id.into();
    if matches!(id, JUNIPER | WILLOW) {
        stamp.kind = subc_protocol::scope::ScopeKind::Head;
        stamp.owner_authorized = true;
        stamp.attributes.agent_id = Some(id.into());
    }
    if id == JUNIPER {
        stamp.project_id = Some("proj_orchard".into());
    }
    binding
}

fn computer(harnesses: &[&str], first_message: u64) -> Fixture {
    crate::runner_assembly::use_for_stand_in();
    let dir = tempfile::tempdir().unwrap();
    let (store, ledger, _) = crate::wire::open_ledger(&retention_ack(dir.path())).unwrap();
    let f = stand_in::fixture_over(dir, OPENCODE2, harnesses, store, ledger);
    f.clock.store(WHEN, SeqCst);
    *f.host.next.lock().unwrap() = first_message;
    f.runner.set_session_holds(true);
    f
}

async fn turn(f: &Fixture, binding: &Binding, id: &str, question: &str, reply: &str) {
    let mut send = json!({"send_id":id,"prompt":question});
    if f.runner
        .session(&binding.session_ref().unwrap())
        .unwrap()
        .is_none()
    {
        send["retention_policy"] = json!({"keep":"forever", "archive_after_days":0,
            "backup":true, "request_dumps":false});
    }
    send_to(f, binding, send).await;
    answer_in(f, binding, reply).await;
    let reference = binding.session_ref().unwrap();
    let session = f.runner.session(&reference).unwrap().unwrap();
    // The stand-in records OpenCode rows. The other two adapters need the same
    // messages in their own formats before the runner can index them.
    let messages = (session.harness != OPENCODE2).then(|| {
        let host_id = &session.host.as_ref().unwrap().id.0;
        let hosts = f.host.sessions.lock().unwrap();
        let rows = &hosts[host_id].rows;
        let user = rows[rows.len() - 2]["id"].as_str().unwrap();
        let assistant = rows[rows.len() - 1]["id"].as_str().unwrap();
        [
            trial_message(&session.harness, user, None, "user", question),
            trial_message(&session.harness, assistant, Some(user), "assistant", reply),
        ]
    });
    f.runner
        .store
        .write(&reference, |tx| {
            let send: SendRecord = tx
                .send(&json!(["prefrontal-core", id]).to_string())?
                .unwrap();
            if let Some(messages) = &messages {
                let inputs = messages
                    .each_ref()
                    .map(|(mid, role, raw, digest)| EntryInput {
                        mid,
                        raw,
                        written_at: f.runner.now(),
                        role,
                        parent_mid: None,
                        origin: "host",
                        host_semantic_digest: digest,
                        entry_digest: digest,
                        run_id: Some(&send.run_id),
                        delivered_as: None,
                        anchor_mid: None,
                        tag_rendered: false,
                    });
                tx.create_lineage(&session.lineage)?;
                tx.append_entries_as(
                    crate::compaction::serializer_profile(&session.harness).unwrap(),
                    &session.lineage,
                    &inputs,
                    SourceCheckpoint::default(),
                )?;
            }
            // If the stand-in's reply didn't end the run through the adapter, store
            // the completed turn the real host would have reported.
            let mut run: RunRecord = tx.run(&send.run_id)?.unwrap();
            if !run.terminal() {
                run.state = "completed".into();
                run.ended_at = Some(f.runner.now());
                tx.put_run(&send.run_id, &run)?;
            }
            Ok(())
        })
        .unwrap();
    f.clock.fetch_add(50, SeqCst);
}

fn trial_message(
    harness: &str,
    mid: &str,
    parent: Option<&str>,
    role: &'static str,
    text: &str,
) -> (String, &'static str, String, String) {
    let content = json!([{"type":"text","text":text}]);
    let body = if harness == PI {
        json!({"type":"message","id":mid,"parentId":parent,
            "timestamp":"2026-12-26T12:00:00.000Z",
            "message":{"role":role,"content":content,"timestamp":WHEN,"stopReason":"stop"}})
    } else {
        json!({"role":role,"content":content})
    };
    let digest = cortexkit_role_llm_runner::content_digest::content_digest(&body);
    (mid.to_owned(), role, body.to_string(), digest)
}

async fn waiting(f: &Fixture, binding: &Binding, text: &str) {
    // A held chat accepts the message but doesn't offer it to a host. This leaves an
    // idle chat with completed turns and one durable pending send.
    let hold = f
        .call(binding, "session.hold", json!({"on":true,"rev":1}))
        .await
        .unwrap();
    assert_eq!(hold["on"], true);
    send_to(f, binding, json!({"send_id":"waiting","prompt":text})).await;
    assert_eq!(handed(f, text), 0);
    let status = send_status(&f.runner, binding).await;
    assert_eq!(status["state"], "pending", "{status}");
}

fn native_place(f: &Fixture, binding: &Binding, folder: &str, content: ContentLocator) {
    // Only the recorded place is needed: the native journals are not in this backup.
    let reference = binding.session_ref().unwrap();
    f.runner
        .store
        .write(&reference, |tx| {
            let mut session: SessionRecord = tx.session()?.unwrap();
            session.project_root = folder.into();
            session.launch.project_root = folder.into();
            session.content = Some(content);
            tx.put_session(&session, f.runner.now())
        })
        .unwrap();
}

fn opencode_content(id: &str) -> ContentLocator {
    ContentLocator::Opencode2 {
        session: format!("native-{id}"),
        server: "/trial/native/opencode2-server".into(),
    }
}

async fn record_computers(output: &Path) {
    let old = computer(&[CLAUDE_CODE, OPENCODE2], 1000);
    let juniper = binding(CLAUDE_CODE, JUNIPER);
    turn(
        &old,
        &juniper,
        "first",
        "Which trees need markers?",
        "Mark the two pear trees.",
    )
    .await;
    turn(
        &old,
        &juniper,
        "second",
        "When should we check the labels?",
        "Check them after the rain.",
    )
    .await;
    waiting(&old, &juniper, "Check the east gate next.").await;
    native_place(
        &old,
        &juniper,
        "/home/orchardist/Orchard",
        ContentLocator::ClaudeCode {
            file: "/trial/native/claude/juniper.jsonl".into(),
            session: "native-juniper".into(),
        },
    );
    let letters = binding(OPENCODE2, LETTERS);
    turn(
        &old,
        &letters,
        "first",
        "Please make a backup of the letters.",
        "The letters are ready to back up.",
    )
    .await;
    native_place(
        &old,
        &letters,
        "/home/orchardist/Letters",
        opencode_content("letters"),
    );

    let new = computer(&[PI, OPENCODE2], 2000);
    let willow = binding(PI, WILLOW);
    turn(
        &new,
        &willow,
        "first",
        "Write down the opening hours.",
        "The gate opens at nine.",
    )
    .await;
    waiting(&new, &willow, WILLOW_WAITING).await;
    native_place(
        &new,
        &willow,
        "/home/new",
        ContentLocator::Pi {
            file: "/trial/native/pi/willow.jsonl".into(),
            session: "native-willow".into(),
        },
    );
    let notes = binding(OPENCODE2, NOTES);
    turn(
        &new,
        &notes,
        "first",
        "Give the notes a title.",
        "Use Weekend plans.",
    )
    .await;
    native_place(&new, &notes, "/home/new/Notes", opencode_content("notes"));

    let old = close_computer(old);
    let new = close_computer(new);
    write_prepared(old.path(), &output.join("prepared"));
    copy_tree(new.path(), &output.join("here"));
}

fn close_computer(f: Fixture) -> tempfile::TempDir {
    f.ledger
        .lock()
        .unwrap()
        .high_water()
        .unwrap()
        .close()
        .unwrap();
    crate::payer::store::open(&crate::payer::store::path(f._dir.path())).unwrap();
    f._dir
}

fn copy_tree(from: &Path, to: &Path) {
    fs::create_dir(to).unwrap();
    for entry in fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        let kind = entry.file_type().unwrap();
        let destination = to.join(entry.file_name());
        if kind.is_dir() {
            copy_tree(&entry.path(), &destination);
        } else {
            assert!(kind.is_file(), "not a regular file: {:?}", entry.path());
            fs::copy(entry.path(), destination).unwrap();
        }
    }
}

fn write_json(path: &Path, value: &Value) {
    fs::write(
        path,
        format!("{}\n", serde_json::to_string_pretty(value).unwrap()),
    )
    .unwrap();
}

fn write_prepared(data: &Path, folder: &Path) {
    let stores: Value =
        serde_json::from_str(include_str!("../../../../scripts/release/stores.json")).unwrap();
    let mut formats: Value =
        serde_json::from_str(include_str!("../../../../scripts/release/formats.json")).unwrap();
    formats
        .as_object_mut()
        .unwrap()
        .extend(stores.as_object().unwrap().clone());
    let mut entries = Vec::new();
    for (name, source, file, to, to_is) in [
        ("store", "store.db", "store.db", "store.db", "file"),
        (
            "payer",
            "payer/payer.db",
            "study-payer.sqlite",
            "payer/payer.db",
            "file",
        ),
        (
            "removals",
            "removals/journal",
            "journal",
            "removals",
            "folder",
        ),
    ] {
        let dir = folder.join(name);
        let destination = dir.join(file);
        if to_is == "file" {
            copy_database(&data.join(source), &destination);
        } else {
            fs::create_dir_all(&dir).unwrap();
            fs::copy(data.join(source), &destination).unwrap();
        }
        let file_hex = Sha256::digest(fs::read(destination).unwrap());
        let digest = format!("{:x}", Sha256::digest(format!("{file_hex:x}  {file}\n")));
        entries.push(json!({"id":format!("thalamus-harness/{name}"), "path":name,
            "read_at_ms":WHEN, "to":to, "to_is":to_is, "formats":formats, "digest":digest}));
    }
    write_json(
        &folder.join("restore.json"),
        &json!({"format":"engram-restore/v1",
        "module":"thalamus-harness", "run":"rr_TRIAL", "restore_run":"rr_TRIAL",
        "undo":"/replace/with/private/undo", "computer":{"name":"Study","machine_id":"old-study"},
        "made_at_ms":WHEN, "this_computer":false, "entries":entries}),
    );
}

async fn request(
    runner: &crate::runner::Runner,
    binding: &Binding,
    method: &str,
    params: Value,
) -> Result<Value, crate::runner::Refusal> {
    let body = json!({"method":method, "params":params}).to_string();
    runner
        .dispatch(binding, body.as_bytes())
        .await
        .map(|reply| serde_json::from_str(&reply).unwrap())
}

async fn send_status(runner: &crate::runner::Runner, binding: &Binding) -> Value {
    request(
        runner,
        binding,
        "session.send_status",
        json!({"send_id":"waiting"}),
    )
    .await
    .unwrap()
}

fn restore(bin: &Path, data: &Path, run: Option<&Path>, args: &[&Path], result: &str) -> Value {
    let mut command = Command::new(bin);
    command.arg("restore").args(args).arg("--json");
    if let Some(connection) = run {
        command.args(["--run", SERVICE_RUN]);
        command
            .env_clear()
            .env("HOME", connection.parent().unwrap())
            .env("SUBC_CONNECTION_FILE", connection);
    } else {
        command.arg("--into").arg(data);
    }
    println!("$ {command:?}");
    let output = command.output().unwrap();
    let stdout = String::from_utf8(output.stdout).unwrap();
    let stderr = String::from_utf8(output.stderr).unwrap();
    print!("{stdout}{stderr}");
    assert!(output.status.success(), "{command:?}: {}", output.status);
    let answer: Value = serde_json::from_str(stdout.lines().last().unwrap()).unwrap();
    assert_eq!(answer["result"], result, "{answer}");
    assert_eq!(answer["code"], result, "{answer}");
    answer
}

struct RestoreService {
    connection: PathBuf,
    reply: Arc<Mutex<Value>>,
}

impl RestoreService {
    async fn start(root: &Path) -> Self {
        let socket = root.join("restore-service.sock");
        let listener = tokio::net::UnixListener::bind(&socket).unwrap();
        let connection = root.join("restore-service.json");
        let key = vec![8; 32];
        let daemon_id = [10; 16];
        let version = "0.52.36";
        write_connection(&connection, 1, &key, daemon_id, version);
        let mut file: Value = serde_json::from_slice(&fs::read(&connection).unwrap()).unwrap();
        file["local_endpoint"] = json!({"kind":"unix", "path":socket});
        write_json(&connection, &file);
        let reply = Arc::new(Mutex::new(Value::Null));
        let next_reply = reply.clone();
        tokio::spawn(async move {
            let mut clients = tokio::task::JoinSet::new();
            loop {
                tokio::select! {
                    accepted = listener.accept() => {
                        let (mut client, _) = accepted.unwrap();
                        let key = key.clone();
                        let next_reply = next_reply.clone();
                        clients.spawn(async move {
                            if authenticate_server(&mut client, &key, &daemon_id, version, Duration::from_secs(60)).await.is_err() {
                                return;
                            }
                            while let Ok(Some(frame)) = read_frame(&mut client).await {
                                if frame.header.ty != FrameType::Request {
                                    continue;
                                }
                                let request: Value = serde_json::from_slice(&frame.body).unwrap();
                                assert_eq!(frame.header.channel, 0, "{request}");
                                let answer = match request["op"].as_str().unwrap() {
                                    "server.describe" => json!({"op":"server.describe","protocol_ver":2,
                                        "subc_ops":["restore.run"],"capabilities":[],"connected_clients":1}),
                                    "restore.run" => {
                                        assert_eq!(request["run"], SERVICE_RUN);
                                        next_reply.lock().unwrap().clone()
                                    }
                                    other => panic!("unexpected restore service operation {other}"),
                                };
                                let response = Frame::build(FrameType::Response, Flags(0), 0, 0,
                                    frame.header.corr, serde_json::to_vec(&answer).unwrap()).unwrap();
                                if write_frame(&mut client, &response).await.is_err() { break; }
                            }
                        });
                    }
                    finished = clients.join_next(), if !clients.is_empty() => {
                        finished.unwrap().unwrap();
                    }
                }
            }
        });
        Self { connection, reply }
    }

    fn step(&self, phase: &str, data: &Path, folder: &Path, undo: &Path) -> &Path {
        let mut plan = json!({"schema":"cortexkit.restore-plan/v1", "this_computer":false,
            "lost":{"name":"Study","machine_id":"old-study"}, "here":{"machine_id":"new-notes"},
            "joined":false, "backup":{"account_id":"trial-account","device":"old-study",
                "manifest_id":BACKUP_RUN,"commit_hash":"ab".repeat(32),"made_at_ms":WHEN},
            "modules":[{"module":crate::MODULE_ID,"version":env!("CARGO_PKG_VERSION"),
                "how":"command","after":[],"replaces":"folder",
                "entries":["thalamus-harness/store","thalamus-harness/payer","thalamus-harness/removals"],
                "comes_back":[{"what":"chats","count":2}],"lost_here":[]}],
            "secrets":{},"left_out":[],"space":[]});
        // All keys are ASCII and all numbers are integers, so sorted JSON gives the
        // plan's canonical bytes for these invented values.
        plan.sort_all_objects();
        let plan_sha = format!("{:x}", Sha256::digest(serde_json::to_vec(&plan).unwrap()));
        let mut step = json!({"module":crate::MODULE_ID,"phase":phase,
            "storage":retention_ack(data).storage.unwrap()});
        if matches!(phase, "check" | "place") {
            step["folder"] = json!(folder);
            let bytes = fs::read(folder.join("restore.json")).unwrap();
            step["document_sha256"] = json!(format!("{:x}", Sha256::digest(bytes)));
        }
        if phase != "here" {
            step["undo"] = json!(undo);
        }
        *self.reply.lock().unwrap() = json!({"op":"restore.run","run":SERVICE_RUN,"state":"running",
            "confirmed_at_ms":WHEN,"plan_sha256":plan_sha,"plan":plan,"step":step});
        &self.connection
    }
}

const READ_STORE: &str = r#"import sqlite3

with sqlite3.connect("file:store.db?mode=ro", uri=True) as db:
    print(db.execute("PRAGMA integrity_check").fetchone()[0])
    for ref, name, harness in db.execute("""
        SELECT session_ref, json_extract(record,'$.session'), json_extract(record,'$.harness')
        FROM harness_runner_session ORDER BY 2
    """):
        mids = db.execute("""
            SELECT ordinal, mid FROM harness_runner_message_index
            WHERE session_ref=? ORDER BY ordinal, mid
        """, (ref,))
        done = db.execute("""
            SELECT count(*) FROM harness_runner_run
            WHERE session_ref=? AND json_extract(summary,'$.state')='completed'
        """, (ref,)).fetchone()[0]
        waiting = db.execute("""
            SELECT coalesce(json_extract(record,'$.delivered.as'),'pending') FROM harness_runner_send
            WHERE session_ref=? AND send_id='["prefrontal-core","waiting"]'
        """, (ref,)).fetchone()
        messages = ",".join(f"{n}:{mid}" for n, mid in mids)
        print(f"{name}|{harness}|{done}|{waiting[0] if waiting else '-'}|{messages}")"#;

fn read_store(data: &Path, stage: &str) -> String {
    println!("\n{stage}\n$ python3 - <<'PY'\n{READ_STORE}\nPY");
    let mut child = Command::new("python3")
        .arg("-")
        .current_dir(data)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    writeln!(child.stdin.take().unwrap(), "{READ_STORE}").unwrap();
    let output = child.wait_with_output().unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8(output.stdout).unwrap();
    assert_eq!(stdout.lines().next(), Some("ok"));
    print!("{stdout}");
    stdout
}

fn assert_recorded_chats(report: &str, expected: &[(&str, &str, usize, &str)]) {
    let rows: Vec<_> = report.lines().skip(1).collect();
    assert_eq!(rows.len(), expected.len(), "{report}");
    for (row, (id, harness, turns, waiting)) in rows.into_iter().zip(expected) {
        let prefix = format!("{id}|{harness}|{turns}|{waiting}|");
        let messages = row
            .strip_prefix(&prefix)
            .unwrap_or_else(|| panic!("expected {prefix}: {row}"));
        let mids: Vec<_> = messages.split(',').collect();
        assert_eq!(mids.len(), turns * 2, "{row}");
        for (i, numbered_mid) in mids.into_iter().enumerate() {
            let (n, mid) = numbered_mid.split_once(':').unwrap();
            assert_eq!(n.parse::<usize>().unwrap(), i + 1, "{row}");
            assert!(!mid.is_empty(), "{row}");
        }
    }
}

async fn start_restored_runner(data: &Path) {
    let (store, ledger, root) = crate::wire::open_ledger(&retention_ack(data)).unwrap();
    assert!(!data.join("restore-from-backup").exists());
    let high_water = ledger.lock().unwrap().high_water().unwrap();
    let health = Arc::new(crate::health::Health::default());
    let opened = crate::wire::open_runner(
        &store,
        &ledger,
        &root,
        high_water.clone(),
        &health,
        &root.join("subc.json"),
        None,
        &Default::default(),
        &crate::module_secrets::Secrets::stand_in(),
        &Default::default(),
        &crate::harness_programs::Programs::stand_in(&root),
        Default::default(),
    )
    .expect("missing agents' programs must not prevent the runner from opening");
    assert!(opened.opencode2.is_none() && opened.pi.is_none() && opened.claude_code.is_none());
    let juniper = binding(CLAUDE_CODE, JUNIPER);
    let letters = binding(OPENCODE2, LETTERS);
    let willow = binding(PI, WILLOW);
    for (chat, id) in [(&juniper, JUNIPER), (&letters, LETTERS)] {
        let refusal = request(&opened.runner, chat, "session.read", json!({}))
            .await
            .unwrap_err();
        assert_eq!(refusal.code, "session_restoring", "{refusal:?}");
        println!("session.read {id}: {}", refusal.code);
    }
    let ended = send_status(&opened.runner, &juniper).await;
    assert_eq!(ended["delivered"], json!({"as":"unknown"}), "{ended}");
    let kept = send_status(&opened.runner, &willow).await;
    assert_eq!(kept["state"], "pending", "{kept}");
    let prompt = opened
        .runner
        .store
        .read(&willow.session_ref().unwrap(), |tx| {
            tx.send::<SendRecord>(&json!(["prefrontal-core", "waiting"]).to_string())
        })
        .unwrap()
        .unwrap()
        .prompt;
    assert_eq!(prompt.as_deref(), Some(WILLOW_WAITING));
    println!("Juniper's waiting send: {ended}\nWillow's waiting send: {kept}");
    high_water.close().unwrap();
}

fn write_connection(connection: &Path, port: u16, key: &[u8], daemon_id: [u8; 16], version: &str) {
    connection_file::write_atomic(
        connection,
        &ConnectionInfo {
            schema: 1,
            wire_version: Some(2),
            endpoints: vec![Endpoint {
                host: "127.0.0.1".into(),
                port,
            }],
            key: key.to_vec(),
            daemon_id,
            pid: std::process::id(),
            daemon_ver: version.into(),
        },
    )
    .unwrap();
}

/// Start the shipping program with an empty home. The private control connection gives it
/// its store, but the stand-in service makes no model or backup-stream routes available.
async fn start_release(bin: &Path, rig: &Path, data: &Path) {
    let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
        .await
        .unwrap();
    let connection = rig.join("connection.json");
    let home = rig.join("home");
    fs::create_dir(&home).unwrap();
    let key = vec![7; 32];
    let daemon_id = [9; 16];
    let version = "0.49.3";
    write_connection(
        &connection,
        listener.local_addr().unwrap().port(),
        &key,
        daemon_id,
        version,
    );
    let log_path = rig.join("startup.log");
    let log = fs::File::create(&log_path).unwrap();
    let mut child = tokio::process::Command::new(bin)
        .args([Path::new("--subc"), &connection])
        .env_clear()
        .env("HOME", &home)
        .env("PATH", "/usr/bin:/bin")
        .env("XDG_DATA_HOME", home.join("data"))
        .env("XDG_CONFIG_HOME", home.join("config"))
        .stdout(log.try_clone().unwrap())
        .stderr(log)
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let (mut control, _) = tokio::time::timeout(Duration::from_secs(10), listener.accept())
        .await
        .unwrap_or_else(|_| {
            panic!(
                "no module control connection: {}",
                fs::read_to_string(&log_path).unwrap()
            )
        })
        .unwrap();
    authenticate_server(
        &mut control,
        &key,
        &daemon_id,
        version,
        Duration::from_secs(60),
    )
    .await
    .unwrap();
    let hello = read_frame(&mut control).await.unwrap().unwrap();
    assert_eq!(hello.header.ty, FrameType::Hello);
    let ack = retention_ack(data);
    write_frame(
        &mut control,
        &Frame::build(
            FrameType::HelloAck,
            Flags(0),
            0,
            0,
            hello.header.corr,
            serde_json::to_vec(&ack).unwrap(),
        )
        .unwrap(),
    )
    .await
    .unwrap();

    tokio::spawn(async move {
        let state = crate::module_secrets::test_daemon::State::default();
        let mut clients = tokio::task::JoinSet::new();
        loop {
            tokio::select! {
                accepted = listener.accept() => {
                    clients.spawn(crate::module_secrets::test_daemon::serve(
                        accepted.unwrap().0, key.clone(), daemon_id, version.into(), state.clone()));
                }
                _ = clients.join_next(), if !clients.is_empty() => {},
            }
        }
    });
    let mut report = Value::Null;
    let ready = tokio::time::timeout(Duration::from_secs(30), async {
        for corr in 1.. {
            let request = Frame::build(
                FrameType::Request,
                Flags(0),
                0,
                0,
                corr,
                br#"{"op":"health.check"}"#.to_vec(),
            )
            .unwrap();
            write_frame(&mut control, &request).await.unwrap();
            loop {
                let frame = read_frame(&mut control).await.unwrap().unwrap();
                if frame.header.ty == FrameType::Response && frame.header.corr == corr {
                    report = serde_json::from_slice(&frame.body).unwrap();
                    break;
                }
            }
            if report["metrics"]["components"]["agent_streams"]["ready"] == true {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await;
    assert!(
        ready.is_ok(),
        "module didn't start: {report}; {}",
        fs::read_to_string(&log_path).unwrap()
    );
    assert_eq!(
        report["metrics"]["components"]["store"]["ready"], true,
        "{report}"
    );
    assert!(child.try_wait().unwrap().is_none());
    println!("Running release health.check: {report}");
    drop(control);
    let status = tokio::time::timeout(Duration::from_secs(30), child.wait())
        .await
        .unwrap()
        .unwrap();
    assert!(
        status.success(),
        "{status}: {}",
        fs::read_to_string(&log_path).unwrap()
    );
}

fn write_expect(output: &Path, before: &str, after: &str) {
    let page = format!(
        "# Third-Party Harnesses restore trial\n\n\
         Copy `here/` into the stopped module's `cortexkit/thalamus-harness/` data folder. \
         Start with the service and Credential Vault (`claustrum`); no provider login is needed. \
         Do not install agent programs or send messages. In `prepared/restore.json`, put the \
         backup id in `run` and the service run id in `restore_run` (both start as `rr_TRIAL`). \
         Set `undo` to the service's private undo directory before computing the document digest. \
         Leave `old-study` and the entry digests unchanged; no machine id in the store needs editing.\n\n\
         Use the real `ck restore`, which passes `--run` to the module. After each finished step, \
         run this from the module's data folder. The columns are chat id, program, finished turns, \
         delivery of the waiting send (if there is one), and stored message numbers and ids.\n\n\
         ```sh\npython3 - <<'PY'\n{READ_STORE}\nPY\n```\n\n\
         Before restore, and again after undo:\n\n```text\n{before}```\n\n\
         After restore and start:\n\n```text\n{after}```\n\n\
         Juniper's waiting send ends as `unknown`: Study may have sent it after the backup, \
         but this computer never sends it. Willow's waiting send stays pending. The restored \
         chat files are not included. `session.read` for Juniper and Letters answers \
         `session_restoring`; their stored message ids are not proof that their chat files came back. \
         The module still starts. Look in health for `chats_from_backup` while it waits.\n\n\
         After undo and before the next start, the store, payer database and removals journal \
         should match the pre-restore files byte for byte. Lease bytes can change. Undo leaves \
         the restored copy in `taken-back/` inside the service's undo folder.\n"
    );
    fs::write(output.join("expect.md"), page).unwrap();
}

fn check_trial(output: &Path, bin: &Path) {
    let rig = tempfile::tempdir().unwrap();
    let data = rig.path().join("here");
    let folder = rig.path().join("prepared");
    let undo = rig.path().join("undo");
    copy_tree(&output.join("here"), &data);
    copy_tree(&output.join("prepared"), &folder);
    fs::create_dir(&undo).unwrap();
    fs::set_permissions(&undo, fs::Permissions::from_mode(0o700)).unwrap();
    let description = folder.join("restore.json");
    let mut handoff: Value = serde_json::from_slice(&fs::read(&description).unwrap()).unwrap();
    handoff["undo"] = json!(undo);
    handoff["run"] = json!(BACKUP_RUN);
    handoff["restore_run"] = json!(SERVICE_RUN);
    write_json(&description, &handoff);

    let daemon_runtime = tokio::runtime::Runtime::new().unwrap();
    let service = std::env::var_os("THALAMUS_RESTORE_TRIAL_BY_HAND")
        .is_none()
        .then(|| daemon_runtime.block_on(RestoreService::start(rig.path())));
    let step = |phase| {
        service
            .as_ref()
            .map(|service| service.step(phase, &data, &folder, &undo))
    };

    let before = read_store(&data, "Before restore");
    let lost = read_store(&folder.join("store"), "Study's backup");
    assert_recorded_chats(
        &lost,
        &[
            (JUNIPER, CLAUDE_CODE, 2, "pending"),
            (LETTERS, OPENCODE2, 1, "-"),
        ],
    );
    assert_recorded_chats(
        &before,
        &[(WILLOW, PI, 1, "pending"), (NOTES, OPENCODE2, 1, "-")],
    );
    let before_files = snapshot(&data);
    let here = restore(bin, &data, step("here"), &[Path::new("--here")], "nothing");
    assert_eq!(here["here_now"], json!([]));
    let check = restore(
        bin,
        &data,
        step("check"),
        &[&folder, Path::new("--check")],
        "would_place",
    );
    assert_eq!(check["comes_back"], json!([{"what":"chats","count":2}]));
    assert_eq!(check["here_now"], json!([]));
    assert!(
        snapshot(&data) == before_files,
        "check changed the original files"
    );
    let placed = restore(bin, &data, step("place"), &[&folder], "placed");
    assert_eq!(placed["undo"], json!(undo));
    assert!(data.join("restore-from-backup").is_file());
    tokio::runtime::Runtime::new()
        .unwrap()
        .block_on(start_release(bin, rig.path(), &data));
    assert!(!data.join("restore-from-backup").exists());
    tokio::runtime::Runtime::new()
        .unwrap()
        .block_on(start_restored_runner(&data));
    let after = read_store(&data, "After restore and start");
    let expected_lost = lost
        .lines()
        .skip(1)
        .map(|row| row.replace("|pending|", "|unknown|"));
    let mut rows: Vec<_> = expected_lost
        .chain(before.lines().skip(1).map(str::to_owned))
        .collect();
    rows.sort_unstable();
    assert_eq!(after.lines().skip(1).collect::<Vec<_>>(), rows);

    restore(
        bin,
        &data,
        step("undo"),
        &[Path::new("--undo"), &undo],
        "undone",
    );
    if service.is_some() {
        assert!(undo.join("taken-back/store.db").is_file());
    }
    assert_eq!(read_store(&data, "After undo"), before);
    let after_files = snapshot(&data);
    for file in ["store.db", "payer/payer.db", "removals/journal"] {
        let file = Path::new(file);
        assert!(before_files.contains_key(file), "no original {file:?}");
        assert!(
            after_files.get(file) == before_files.get(file),
            "undo changed {file:?}"
        );
    }
    println!("Undo restored store.db, payer/payer.db and removals/journal byte for byte.");
    write_expect(output, &before, &after);
}

#[test]
#[ignore = "writes a private bundle to THALAMUS_RESTORE_TRIAL_DIR and needs THALAMUS_RESTORE_TRIAL_BIN"]
fn record_the_whole_computer_restore_trial() {
    let output = PathBuf::from(std::env::var_os("THALAMUS_RESTORE_TRIAL_DIR").unwrap());
    let bin = PathBuf::from(std::env::var_os("THALAMUS_RESTORE_TRIAL_BIN").unwrap());
    fs::create_dir(&output).expect("give the trial a new, empty output directory");
    tokio::runtime::Runtime::new()
        .unwrap()
        .block_on(record_computers(&output));
    check_trial(&output, &bin);
}
