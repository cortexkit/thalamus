//! A computer is lost after its backup was made, and the backup is taken into use on another
//! one whose module has started once. The runner is the real one, on a stand-in host and a
//! stand-in session door.

use super::tests::{retention_ack, snapshot};
use crate::agent_streams::bring_back::{self, Residence};
use crate::agent_streams::door::DoorError;
use crate::agent_streams::producer::{Driver, FileHosts, Parts, RunnerHeads};
use crate::agent_streams::stand_in::StandInDoor;
use crate::agent_streams::{ContainerNaming, Pacing, Restorer};
use crate::runner::host::{OPENCODE2, PI};
use crate::runner::stand_in::{self, Fixture};
use crate::runner::store::harness_content::ContentLocator;
use crate::runner::{Binding, RunRecord, SessionRecord};
use serde_json::{json, Value};
use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;

#[path = "carry_tests.rs"]
mod carry;

const WAITING: &str = "the message that waited in line";

/// Chat `streamed` is a Pi one, whose file a stream can bring back.
fn chat(name: &str) -> Binding {
    let mut binding = stand_in::owner();
    let harness = if name == "streamed" { PI } else { OPENCODE2 };
    binding.identity = subc_protocol::BindIdentity::new(harness, name);
    binding
}

fn reference(name: &str) -> String {
    chat(name).session_ref().unwrap()
}

fn name_agent(f: &Fixture, name: &str) {
    f.runner
        .store
        .write(&reference(name), |tx| {
            let mut session = tx.session::<SessionRecord>()?.unwrap();
            session.launch.agent = Some(format!("agent-{name}"));
            tx.put_session(&session, f.runner.now())
        })
        .unwrap();
}

async fn send(f: &Fixture, name: &str, text: &str, id: &str) {
    send_to(f, &chat(name), json!({"prompt": text, "send_id": id})).await;
}

async fn answer(f: &Fixture, name: &str) {
    answer_in(f, &chat(name), "done").await;
}

pub(super) async fn send_to(f: &Fixture, binding: &Binding, message: Value) {
    f.call(binding, "session.send", message).await.unwrap();
    let reference = binding.session_ref().unwrap();
    f.handover_finished(&reference).await;
    f.observe(&reference).await;
}

pub(super) async fn answer_in(f: &Fixture, binding: &Binding, text: &str) {
    let reference = binding.session_ref().unwrap();
    let host = f.runner.session(&reference).unwrap().unwrap().host;
    f.host.answer(&host.unwrap().id.0, text);
    f.observe(&reference).await;
}

fn runs(f: &Fixture, name: &str) -> Vec<RunRecord> {
    let store = &f.runner.store;
    store
        .read(&reference(name), |tx| tx.run_summaries())
        .unwrap()
}

/// How often the host was given the message `text`.
pub(super) fn handed(f: &Fixture, text: &str) -> usize {
    let sessions = f.host.sessions.lock().unwrap();
    sessions
        .values()
        .flat_map(|session| &session.rows)
        .filter(|row| row["type"] == "user" && row.to_string().contains(text))
        .count()
}

pub(super) fn copy_database(from: &Path, to: &Path) {
    std::fs::create_dir_all(to.parent().unwrap()).unwrap();
    rusqlite::Connection::open(from)
        .unwrap()
        .execute("VACUUM INTO ?1", [to.to_str().unwrap()])
        .unwrap();
}

/// What Backup and Restore puts into its folder for this module.
fn back_up(data: &Path, folder: &Path) {
    copy_database(
        &data.join("store.db"),
        &folder.join("0/thalamus-harness/store.db"),
    );
    copy_database(&data.join("payer/payer.db"), &folder.join("1/payer.db"));
    std::fs::create_dir_all(folder.join("2")).unwrap();
    std::fs::copy(data.join("removals/journal"), folder.join("2/journal")).unwrap();
    for file in ["heads/old", "leases/old"] {
        let file = folder.join("3").join(file);
        std::fs::create_dir_all(file.parent().unwrap()).unwrap();
        std::fs::write(file, "of the old computer").unwrap();
    }
    let description = json!({"format": "engram-restore/v1", "module": "thalamus-harness",
        "run": "r", "computer": {"name": "Studio", "machine_id": "m"}, "made_at_ms": 1,
        "this_computer": false, "entries": [
            {"id": "thalamus-harness/store", "path": "0/thalamus-harness/store.db"},
            {"id": "thalamus-harness/payer", "path": "1"},
            {"id": "thalamus-harness/removals", "path": "2"},
            {"id": "thalamus-harness/closed-history", "path": "3"}]});
    std::fs::write(folder.join("restore.json"), description.to_string()).unwrap();
}

/// Each attempt at `rows` rows in the payer store of `data`, and the store's incarnation.
fn payer(data: &Path) -> (i64, String) {
    let (store, _) = crate::payer::store::open(&crate::payer::store::path(data)).unwrap();
    let rows = store
        .with_read(|conn| {
            conn.query_row("SELECT count(*) FROM payer_session", [], |row| row.get(0))
        })
        .unwrap();
    (rows, crate::payer::store::incarnation(&store).unwrap())
}

fn write_bills(
    store: &cortexkit_store::SqliteStore,
    clock: &thalamus_high_water::HighWater,
    who: &str,
    count: usize,
) {
    use crate::payer::{report::Row, store};
    store::declare(store, "pi", who, Some(who), 99).unwrap();
    let rows = (1..=count).map(|n| serde_json::from_value::<Row>(json!({
        "attempt_id": format!("{who}-{n}"), "harness": "pi", "session": who,
        "request_kind": "main", "step_ref": format!("step-{n}"), "provider": "provider",
        "model": who, "charge_basis": "api", "auth_selection": "login", "account_ref": "account",
        "outcome": "success", "provider_request_id": format!("request-{n}"),
        "provider_response_id": format!("response-{n}"), "admission_id": "admission", "run_id": "run",
        "turn_id": "turn", "usage_json": format!("{{\"usage\":{{\"input\":{n}}}}}")
    })).unwrap()).collect::<Vec<_>>();
    assert_eq!(store::insert(store, clock, &rows, 123).unwrap().new, count);
}

/// Compare every stored billing field except the sequence the destination assigns.
fn bills(store: &cortexkit_store::SqliteStore) -> Vec<String> {
    store
        .with_read(|db| {
            db.prepare(
                "SELECT json_array(attempt_id, harness, session, request_kind, step_ref,
            recorded_at_ms, provider, model, charge_basis, auth_selection, account_ref, outcome,
            provider_request_id, provider_response_id, usage_json, admission_id, run_id, turn_id)
            FROM payer_record ORDER BY seq",
            )?
            .query_map([], |row| row.get::<_, String>(0))?
            .collect()
        })
        .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn payer_rows_survive_restore_and_undo() {
    crate::runner_assembly::use_for_stand_in();
    let elsewhere = tempfile::tempdir().unwrap();
    let door = Arc::new(StandInDoor::uploading());
    let old = old_computer(&elsewhere.path().join("streamed.jsonl"), &door).await;
    let folder = elsewhere.path().join("restored");
    let open = |path: &Path| crate::payer::store::open(&crate::payer::store::path(path)).unwrap();
    let old_bills = {
        let (store, clock) = open(old._dir.path());
        write_bills(&store, &clock, "backup", 3);
        bills(&store)
    };
    back_up(old._dir.path(), &folder);
    drop(old);

    let here = tempfile::tempdir_in(std::env::temp_dir().canonicalize().unwrap()).unwrap();
    let data = here.path();
    {
        let (_store, ledger, _) = crate::wire::open_ledger(&retention_ack(data)).unwrap();
        ledger
            .lock()
            .unwrap()
            .high_water()
            .unwrap()
            .close()
            .unwrap();
    }
    let (here_bills, incarnation) = {
        let (store, clock) = open(data);
        write_bills(&store, &clock, "here", 2);
        crate::payer::store::declare(&store, "pi", "not-billed-yet", Some("owner"), 98).unwrap();
        clock.close().unwrap();
        (
            bills(&store),
            crate::payer::store::incarnation(&store).unwrap(),
        )
    };
    let before = snapshot(data);
    assert_eq!(restore(&[folder.as_ref(), "--check".as_ref()], data), 0);
    let non_lease = |mut files: std::collections::BTreeMap<PathBuf, Option<Vec<u8>>>| {
        files.retain(|path, _| path.extension().is_none_or(|ext| ext != "lease"));
        files
    };
    assert_eq!(non_lease(snapshot(data)), non_lease(before));
    assert_eq!(restore(&[folder.as_ref()], data), 0);
    let undo = std::fs::read_dir(data.join("restore-undo"))
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .path();
    let cutoff: Value =
        serde_json::from_slice(&std::fs::read(undo.join("PLACED")).unwrap()).unwrap();
    assert_eq!(cutoff["payer_seq"], 3);

    let later = {
        let (store, clock) = open(data);
        let combined = [old_bills, here_bills.clone()].concat();
        assert_eq!(bills(&store), combined, "both sides' bills were kept once");
        assert!(!data.join("payer/carried").exists());
        assert_eq!(
            store
                .with_read(|db| {
                    db.query_row(
                        "SELECT owner_principal, declared_at_ms FROM payer_session WHERE session='not-billed-yet'",
                        [], |r| Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?)),
                    )
                })
                .unwrap(),
            ("owner".into(), 98)
        );
        write_bills(&store, &clock, "after-restore", 2);
        clock.close().unwrap();
        bills(&store).split_off(combined.len())
    };
    assert_eq!(restore(&["--undo".as_ref(), undo.as_ref()], data), 0);
    let expected = [here_bills, later].concat();
    let (store, clock) = open(data);
    assert_eq!(
        bills(&store),
        expected,
        "undo keeps only this computer's bills"
    );
    let mut declared: Vec<_> = crate::payer::store::sessions(&store)
        .unwrap()
        .into_iter()
        .map(|(_, session)| session)
        .collect();
    declared.sort_unstable();
    assert_eq!(
        declared,
        ["after-restore", "here", "not-billed-yet"],
        "undo leaves backup-only declarations behind"
    );
    assert_eq!(
        crate::payer::store::incarnation(&store).unwrap(),
        incarnation
    );
    assert_eq!(
        crate::payer::store::delete_read(&store, 124 + crate::payer::store::GRACE_MS, |_, _| true)
            .unwrap(),
        0
    );
    clock.close().unwrap();
    drop(store);
    drop(clock);
    assert_eq!(
        bills(&open(data).0),
        expected,
        "another start cannot reimport bills"
    );
}

fn producer(f: &Fixture, door: &Arc<StandInDoor>) -> Driver {
    Driver::new(Parts {
        store: f.store.clone(),
        door: door.clone(),
        heads: Arc::new(RunnerHeads::new(f.store.clone(), &f.runner)),
        hosts: Arc::new(FileHosts("1".into())),
        pacing: Pacing {
            backoff_start: Duration::ZERO,
            backoff_max: Duration::ZERO,
            poll: Duration::ZERO,
            sweep: Duration::ZERO,
            ..Pacing::default()
        },
        naming: ContainerNaming::SessionRef,
        restored: false,
        stops: Arc::new(|_| {}),
    })
    .unwrap()
}

/// The module that says on which computer an agent lives. It knows none of these chats.
struct NoAgents;

#[async_trait::async_trait]
impl Residence for NoAgents {
    async fn residence(&self, _: &str) -> Result<Value, DoorError> {
        Ok(json!({"state": "not_registered"}))
    }
}

/// The old computer with its chats, and the door to its streams. Chat `streamed` has a file
/// of its harness, at `file`.
async fn old_computer(file: &Path, door: &Arc<StandInDoor>) -> Fixture {
    let f = stand_in::fixture_for_harness_move(OPENCODE2, PI);
    f.clock.store(crate::now().0, Ordering::SeqCst);
    f.runner.set_resume_after_restart(true);
    for name in ["streamed", "waiting", "open", "cut", "command"] {
        let policy = json!({"keep":"forever", "archive_after_days":0, "backup":true,
            "request_dumps":false});
        let first = json!({"prompt": format!("hello {name}"), "send_id": "first",
            "retention_policy": policy});
        f.call(&chat(name), "session.send", first).await.unwrap();
        f.handover_finished(&reference(name)).await;
        f.observe(&reference(name)).await;
    }
    answer(&f, "command").await;
    send(&f, "waiting", WAITING, "second").await;
    assert_eq!(handed(&f, WAITING), 0);
    f.runner
        .seal_session_restart(&reference("cut"), "runner_shutdown")
        .await
        .unwrap();
    let runs = runs(&f, "cut");
    assert!(runs[0].is_waiting_for_restart(), "{runs:?}");
    let command = serde_json::from_value(json!({"invocation_id": "i", "call_key": "uc_i",
        "provider": "aft", "first": null, "latest": null, "forwarded": false, "progress": [],
        "seen": [], "started_ms": f.runner.now(), "next_pull_ms": f.runner.now(),
        "terminal_ms": null}))
    .unwrap();
    f.runner
        .store
        .write(&reference("command"), |tx| tx.put_user_command(&command))
        .unwrap();

    std::fs::write(file, "{\"message\":\"before the backup\"}\n").unwrap();
    // The new computer has the chat's folder at the same place.
    let folder = file.parent().unwrap().to_str().unwrap().to_owned();
    f.runner
        .store
        .write(&reference("streamed"), |tx| {
            let mut session = tx.session::<SessionRecord>()?.unwrap();
            session.project_root = folder.clone();
            session.launch.project_root = folder;
            session.content = Some(ContentLocator::Pi {
                file: file.to_path_buf(),
                session: "native-streamed".into(),
            });
            tx.put_session(&session, 1)
        })
        .unwrap();
    producer(&f, door).settle().await;
    let (payers, _) = crate::payer::store::open(&crate::payer::store::path(f._dir.path())).unwrap();
    crate::payer::store::declare(&payers, "pi", "streamed", None, 1).unwrap();
    f
}

fn restore(args: &[&std::ffi::OsStr], data: &Path) -> i32 {
    let into = ["--into".as_ref(), data.as_os_str()];
    super::run_restore(args.iter().chain(&into).map(|arg| arg.to_os_string()))
}

/// What was said in chat `streamed` after its computer's last backup of the store: a question
/// with a tool call and its answer, and one whose answer the loss of the computer cut off.
fn said_later() -> Vec<Value> {
    let entry = |id: &str, message: Value| {
        json!({"type": "message", "id": id, "parentId": null,
            "timestamp": "2026-10-31T10:00:00.000Z", "message": message})
    };
    let text = |text: &str| json!({"type": "text", "text": text});
    let call = |id: &str| json!({"type": "toolCall", "id": id, "name": "read", "arguments": {}});
    let user = |id, said| {
        entry(
            id,
            json!({"role": "user", "content": [text(said)], "timestamp": 1}),
        )
    };
    let assistant = |id, content: Value, stop: &str| {
        let message = json!({"role": "assistant", "content": content, "api": "a", "provider": "p",
            "model": "m", "usage": {}, "stopReason": stop, "timestamp": 1});
        entry(id, message)
    };
    let result = json!({"role": "toolResult", "toolCallId": "call-1", "toolName": "read",
        "content": [text("x says hello")], "isError": false, "timestamp": 1});
    vec![
        user("late-1", "What is in x?"),
        assistant("late-2", json!([call("call-1")]), "toolUse"),
        entry("late-3", result),
        assistant("late-4", json!([text("I read it.")]), "stop"),
        user("late-5", "And in y?"),
        assistant(
            "late-6",
            json!([text("I was about to"), call("call-2")]),
            "toolUse",
        ),
    ]
}

/// The start of the module on what is in `dir`, up to where it would serve.
async fn start(dir: tempfile::TempDir, door: &Arc<StandInDoor>) -> Fixture {
    start_with_thaw(dir, door, None).await
}

struct NoClosedKeys;

#[async_trait::async_trait]
impl crate::runner::closed::files::ClosedKeys for NoClosedKeys {
    async fn load(
        &self,
        _: &thalamus_harness_archive::DeploymentKey,
        _: bool,
    ) -> Result<(), String> {
        Err("this test does not write sealed parts".into())
    }
}

async fn move_call(
    f: &Fixture,
    name: &str,
    method: &str,
    params: Value,
) -> Result<Value, crate::runner::Refusal> {
    use crate::runner::harness_move::{app, calls};
    let binding = chat(name);
    let caller = binding.principal.as_ref();
    let body = json!({"method": method, "params": params}).to_string();
    if let Some(operation) = calls::operation(body.as_bytes()) {
        return calls::serve(
            &f.runner,
            operation,
            caller,
            Some(&binding),
            body.as_bytes(),
        )
        .await;
    }
    let route = app::admit(method, caller, binding.stamp.is_some(), Some(&binding))?;
    app::serve_route(&f.runner, route, body.as_bytes()).await
}

async fn start_with_thaw(
    dir: tempfile::TempDir,
    door: &Arc<StandInDoor>,
    thaw: Option<bool>,
) -> Fixture {
    let (store, ledger, _) = crate::wire::open_ledger(&retention_ack(dir.path())).unwrap();
    let numbers = ledger.lock().unwrap().high_water().unwrap();
    let restored = crate::agent_streams::restore_reported(numbers.report());
    assert!(restored, "{:?}", numbers.report());
    let listed = bring_back::prepare(&store, restored).unwrap();
    if thaw.is_none() {
        assert!(listed);
    }
    let mut f = stand_in::fixture_over(dir, OPENCODE2, &[OPENCODE2, PI], store.clone(), ledger);
    f.clock.store(crate::now().0, Ordering::SeqCst);
    f.runner.set_resume_after_restart(true);
    *f.host.chat_files.lock().unwrap() = Some(f._dir.path().join("chats"));
    f.host
        .stored_history
        .lock()
        .unwrap()
        .insert(reference("streamed"), said_later());
    crate::high_water::runner_state::settle_lost_sessions(
        &store,
        &numbers,
        &mut crate::high_water::Transition(&f.runner),
    )
    .unwrap();

    if let Some(left) = thaw {
        let session = reference("streamed");
        assert!(
            !f.runner.is_returning(&session),
            "a hold keeps the chat out of bring-back"
        );
        f.runner.set_harness_move_root(f._dir.path().to_path_buf());
        f.runner
            .set_closed_files(crate::runner::closed::files::ClosedFiles::new(
                &f._dir.path().join("closed-history"),
                Arc::new(NoClosedKeys),
            ));
        let abort = move_call(
            &f,
            "streamed",
            "harness_move.abort",
            json!({
                "move_id": "switch", "request_key": "restore-abort"
            }),
        )
        .await
        .unwrap();
        assert_eq!(
            abort,
            if left {
                json!({"lifted": "left"})
            } else {
                json!({})
            }
        );
        let refused = f
            .call(
                &chat("streamed"),
                "session.send",
                json!({"prompt":"too soon", "send_id":"too-soon"}),
            )
            .await
            .unwrap_err();
        assert_eq!(refused.code, "session_restoring");
        assert_eq!(handed(&f, "too soon"), 0);
        if left {
            // Restart after the thaw, but before the recovery job can fetch a file.
            f.restart();
            f.runner.set_resume_after_restart(true);
            assert!(f.runner.is_returning(&session));
            crate::high_water::runner_state::settle_lost_sessions(
                &store,
                &numbers,
                &mut crate::high_water::Transition(&f.runner),
            )
            .unwrap();
        }
    }

    let refused = f.call(&chat("streamed"), "session.read", json!({})).await;
    assert_eq!(refused.unwrap_err().code, "session_restoring");
    let restorer = Restorer::new(store.clone(), door.clone(), &f.runner, None)
        .unwrap()
        .with_move_cursors(store.clone())
        .unwrap();
    let service = bring_back::Service::start(
        store,
        door.clone(),
        Arc::new(NoAgents),
        Arc::new(restorer),
        &f.runner,
    );
    let back = async {
        while f.runner.is_returning(&reference("streamed")) {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    };
    if tokio::time::timeout(Duration::from_secs(60), back)
        .await
        .is_err()
    {
        panic!("not back: {:?}", service.status.lock().unwrap());
    }
    f.runner.recover().await.unwrap();
    for _ in 0..5 {
        f.clock.fetch_add(1_000, Ordering::SeqCst);
        f.runner.sweep().await;
    }
    f
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn restored_move_thaw_brings_back_the_missing_harness_file_before_sending() {
    crate::runner_assembly::use_for_stand_in();
    for left in [false, true] {
        let (_elsewhere, dir, door) = restore_switch(left).await;
        let new = start_with_thaw(dir, &door, Some(left)).await;
        assert!(new
            ._dir
            .path()
            .join("chats/native-streamed.jsonl")
            .is_file());
        assert!(!new.runner.restore_waits(&reference("streamed")));
        send(&new, "streamed", "after the thaw", "next").await;
        assert_eq!(handed(&new, "after the thaw"), 1);
    }
}

async fn restore_switch(left: bool) -> (tempfile::TempDir, tempfile::TempDir, Arc<StandInDoor>) {
    let elsewhere = tempfile::tempdir().unwrap();
    let file = elsewhere.path().join("streamed.jsonl");
    let door = Arc::new(StandInDoor::uploading());
    let old = old_computer(&file, &door).await;
    name_agent(&old, "streamed");
    let session = reference("streamed");
    let cut = "0123456789abcdef0123456789abcdef";
    let frozen = json!({"through": null, "sealed": null, "exported_to": "broca"});
    old.store
        .with_conn_fenced(|tx| {
            tx.execute("INSERT INTO runner_move_cut VALUES (?1,'[]','none')", [cut])?;
            tx.execute(
                "INSERT INTO runner_move_reply VALUES (?1,'harness_move.freeze',?2,'{}')",
                [cut, &json!(session).to_string()],
            )?;
            if left {
                tx.execute(
                    "INSERT INTO runner_move_freeze VALUES (?1,?2,'streamed','native-streamed')",
                    [&session, cut],
                )?;
            }
            tx.execute(
                "INSERT INTO harness_runner_sealed_move(cut_id,move_id,source,frozen,left_at)
                        VALUES (?1,'switch',?2,?3,?4)",
                rusqlite::params![cut, session, frozen.to_string(), left.then_some(1)],
            )?;
            Ok(())
        })
        .unwrap();
    let folder = elsewhere.path().join("restored");
    back_up(old._dir.path(), &folder);
    drop(old);
    std::fs::remove_file(&file).unwrap();
    door.keep_only_in_cloud(&session);
    let dir = tempfile::tempdir_in(std::env::temp_dir().canonicalize().unwrap()).unwrap();
    {
        let (_store, ledger, _) = crate::wire::open_ledger(&retention_ack(dir.path())).unwrap();
        ledger
            .lock()
            .unwrap()
            .high_water()
            .unwrap()
            .close()
            .unwrap();
    }
    payer(dir.path());
    assert_eq!(restore(&[folder.as_ref()], dir.path()), 0);
    (elsewhere, dir, door)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn restored_move_wire_starts_while_a_file_is_held() {
    crate::runner_assembly::use_for_stand_in();
    let (_elsewhere, dir, _door) = restore_switch(true).await;
    let (store, ledger, root) = crate::wire::open_ledger(&retention_ack(dir.path())).unwrap();
    let high_water = ledger.lock().unwrap().high_water().unwrap();
    let restored = crate::agent_streams::restore_reported(high_water.report());
    assert!(restored);
    bring_back::prepare(&store, restored).unwrap();
    let session = reference("streamed");
    let summaries_owe_work = || {
        store.with_read(|conn| conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM harness_runner_lineage l
              JOIN harness_runner_window w USING(session_ref,lineage)
              WHERE l.session_ref=?1 AND l.entry_count>0 AND l.projection_through IS NOT l.entry_count)",
            [&session], |row| row.get::<_, bool>(0),
        )).unwrap()
    };
    assert!(
        summaries_owe_work(),
        "the fenced chat needs its run summaries rebuilt"
    );
    let opened = crate::wire::open_runner(
        &store,
        &ledger,
        &root,
        high_water,
        &Arc::new(crate::health::Health::default()),
        &root.join("subc.json"),
        None,
        &Default::default(),
        &crate::module_secrets::Secrets::stand_in(),
        &crate::config::tests::at(&root),
        &crate::harness_programs::Programs::stand_in(&root),
        Default::default(),
    )
    .expect("a restored harness move must not stop the module from starting");
    assert!(!summaries_owe_work());
    assert!(opened.runner.has_left(&session));
    assert!(!opened.runner.is_returning(&session));
    let refused = store
        .with_conn_fenced(|tx| {
            tx.execute(
                "UPDATE harness_runner_session SET record=record WHERE session_ref=?1",
                [&session],
            )
        })
        .unwrap_err();
    assert!(
        refused.to_string().contains("session_moving"),
        "{refused:?}"
    );
}

#[tokio::test]
async fn restored_move_leave_refuses_after_a_real_send() {
    let f = stand_in::fixture_for_harness_move(OPENCODE2, PI);
    f.clock.store(crate::now().0, Ordering::SeqCst);
    let name = "waiting";
    send(&f, name, "before the restore", "first").await;
    answer(&f, name).await;
    name_agent(&f, name);
    let data = f._dir.path();
    let path = data.join("store.db");
    let file = thalamus_high_water::restore_install::FileId::of(&path).unwrap();
    std::fs::write(
        data.join("restore-from-backup"),
        json!({
            "placement": uuid::Uuid::new_v4(), "file": file, "sessions": []
        })
        .to_string(),
    )
    .unwrap();
    super::finish_backup_restore(&f.store, &path, |_| {}).unwrap();
    f.runner.set_harness_move_root(data.to_path_buf());
    f.runner
        .set_closed_files(crate::runner::closed::files::ClosedFiles::new(
            &data.join("closed-history"),
            Arc::new(NoClosedKeys),
        ));
    f.clock.fetch_add(100, Ordering::SeqCst);
    send(&f, name, "after the restore", "second").await;
    answer(&f, name).await;
    assert_eq!(handed(&f, "after the restore"), 1);
    assert!(runs(&f, name).iter().all(|run| run.state == "completed"));
    let refused = move_call(
        &f,
        name,
        "sealed_history.leave",
        json!({
            "move_id": "switch", "request_key": "leave"
        }),
    )
    .await
    .unwrap_err();
    assert_eq!(refused.code, "session_not_frozen");
    send(&f, name, "still here", "third").await;
    assert_eq!(handed(&f, "still here"), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_backup_goes_on_on_a_new_computer_and_nothing_runs_a_second_time() {
    crate::runner_assembly::use_for_stand_in();
    let elsewhere = tempfile::tempdir().unwrap();
    let file: PathBuf = elsewhere.path().join("streamed.jsonl");
    let door = Arc::new(StandInDoor::uploading());
    let old = old_computer(&file, &door).await;
    let folder = elsewhere.path().join("restored");
    back_up(old._dir.path(), &folder);
    let (rows, incarnation) = payer(old._dir.path());

    // The old computer goes on: what waited is sent there, and a chat gets a message more.
    answer(&old, "waiting").await;
    assert_eq!(handed(&old, WAITING), 1);
    let whole = "{\"message\":\"before the backup\"}\n{\"message\":\"after the backup\"}\n";
    std::fs::write(&file, whole).unwrap();
    producer(&old, &door).settle().await;
    // Then it is lost.
    drop(old);
    std::fs::remove_file(&file).unwrap();
    door.keep_only_in_cloud(&reference("streamed"));

    // On the new one the module has started once.
    let dir = tempfile::tempdir_in(std::env::temp_dir().canonicalize().unwrap()).unwrap();
    let data = dir.path().to_path_buf();
    {
        let (_store, ledger, _) = crate::wire::open_ledger(&retention_ack(&data)).unwrap();
        let numbers = ledger.lock().unwrap().high_water().unwrap();
        numbers.close().unwrap();
    }
    payer(&data);
    let read_before_the_restore = crate::now().0 + crate::payer::store::GRACE_MS;
    std::thread::sleep(Duration::from_millis(5));
    let before = snapshot(&data);
    assert_eq!(
        restore(
            &[folder.as_ref(), "--check".as_ref(), "--json".as_ref()],
            &data
        ),
        0
    );
    assert_eq!(
        snapshot(&data).keys().collect::<Vec<_>>(),
        before.keys().collect::<Vec<_>>()
    );
    assert_eq!(restore(&[folder.as_ref()], &data), 0);
    assert!(data.join("restore-from-backup").exists());
    // Who wrote the closed messages on the old computer says nothing about this one.
    assert!(data.join("closed-history/heads/old").exists());
    assert!(!data.join("closed-history/leases").exists());
    // Nothing of the payer rows was lost, and no file says what was handed out since. Whoever
    // reads the payer store may have read further than this copy goes, so it starts anew.
    let (placed, anew) = payer(&data);
    assert_eq!(placed, rows);
    assert_ne!(anew, incarnation);
    assert_eq!(payer(&data).1, anew, "only the first start changes it");

    // The reader may have been told of a time after these rows before they came here.
    let (payers, _) = crate::payer::store::open(&crate::payer::store::path(&data)).unwrap();
    let delete = |read: u64| crate::payer::store::delete_read(&payers, read, |_, _| true).unwrap();
    delete(read_before_the_restore);
    assert_eq!(
        crate::payer::store::sessions(&payers).unwrap().len(),
        rows as usize
    );
    delete(crate::now().0 + crate::payer::store::GRACE_MS + 1);
    assert!(crate::payer::store::sessions(&payers).unwrap().is_empty());
    drop(payers);

    let new = start(dir, &door).await;
    assert!(!data.join("restore-from-backup").exists());
    let placed = data.join("chats/native-streamed.jsonl");
    assert_eq!(std::fs::read_to_string(placed).unwrap(), whole);
    assert!(!file.exists(), "the old computer's place is left alone");
    // Its repair after the restore ran before its messages were taken in.
    let affected = |conn: &rusqlite::Connection| {
        conn.query_row("SELECT count(*) FROM high_water_affected", [], |row| {
            row.get::<_, i64>(0)
        })
    };
    assert_eq!(new.store.with_read(affected).unwrap(), 0);
    let user_rows = |f: &Fixture| handed(f, "");
    assert_eq!(user_rows(&new), 0, "no message was given to the host");
    assert_eq!(new.host.restart_offers.load(Ordering::SeqCst), 0);
    for (name, state) in [
        ("streamed", "interrupted"),
        ("waiting", "interrupted"),
        ("open", "interrupted"),
        ("cut", "interrupted"),
        ("command", "completed"),
    ] {
        let runs = runs(&new, name);
        assert!(
            runs.iter().all(|run| run.state == state),
            "{name}: {runs:?}"
        );
    }
    // What the stream had beyond the store is there, and it is over: no run belongs to it.
    let stored = new.runner.stored_mids(&reference("streamed")).unwrap();
    let late: Vec<&String> = stored.iter().skip_while(|mid| *mid != "late-1").collect();
    let expected = ["late-1", "late-2", "late-3", "late-4", "late-5", "late-6"];
    assert_eq!(late, expected, "{stored:?}");
    assert_eq!(runs(&new, "streamed").len(), 1);
    let called = {
        let requests = new.provider.requests.lock().unwrap();
        requests
            .iter()
            .any(|(_, body)| body.to_string().contains("call-"))
    };
    assert!(!called, "a call of the old computer was run");
    let status = json!({"send_id": "second"});
    let told = new
        .call(&chat("waiting"), "session.send_status", status)
        .await
        .unwrap();
    assert_eq!(told["delivered"], json!({"as": "unknown"}), "{told}");
    let command = new
        .call(
            &chat("command"),
            "session.user_command_status",
            json!({"call_key": "uc_i"}),
        )
        .await
        .unwrap();
    assert_eq!(command["state"], "outcome_unknown", "{command}");

    // The chats go on, also the one from the stream.
    for name in ["waiting", "open", "cut", "command", "streamed"] {
        let text = format!("go on with {name}");
        send(&new, name, &text, "next").await;
        assert_eq!(handed(&new, &text), 1, "{name}");
    }
    answer(&new, "waiting").await;
    let told = new
        .call(
            &chat("waiting"),
            "session.send_status",
            json!({"send_id": "next"}),
        )
        .await
        .unwrap();
    assert_eq!(told["state"], "finished", "{told}");
    assert_eq!(handed(&new, WAITING), 0);
}

/// A rollback copy is this computer's own store from a moment ago, so what waits in it is
/// right. The same file placed as a backup's has nothing left to do.
#[tokio::test]
async fn only_a_restore_from_the_backup_ends_what_waits() {
    for (origin, waits) in [("--rollback-snapshot", true), ("--from-backup", false)] {
        let elsewhere = tempfile::tempdir().unwrap();
        let copy = elsewhere.path().join("store.db");
        let dir = {
            let f = stand_in::fixture_for_harness_move(OPENCODE2, PI);
            for (text, id) in [("hello", "first"), (WAITING, "second")] {
                send(&f, "waiting", text, id).await;
            }
            copy_database(&f._dir.path().join("store.db"), &copy);
            f._dir
        };
        let warm = dir
            .path()
            .join("claude-code/sessions/some-chat/keep-warm-v1");
        std::fs::create_dir_all(warm.parent().unwrap()).unwrap();
        std::fs::write(&warm, b"{}").unwrap();
        let args = [
            copy.as_os_str(),
            origin.as_ref(),
            "--into".as_ref(),
            dir.path().as_os_str(),
        ];
        assert_eq!(super::run(args.map(|arg| arg.to_os_string())), 0);
        let (store, ledger, _) = crate::wire::open_ledger(&retention_ack(dir.path())).unwrap();
        let f = stand_in::fixture_over(dir, OPENCODE2, &[OPENCODE2, PI], store, ledger);
        let runner = &f.runner.store;
        let runs: Vec<RunRecord> = runner
            .read(&reference("waiting"), |tx| tx.live_runs())
            .unwrap();
        assert_eq!(!runs.is_empty(), waits, "{origin}: {runs:?}");
        let unhanded = runner
            .read(&reference("waiting"), |tx| tx.has_unsettled_sends())
            .unwrap();
        assert_eq!(unhanded, waits, "{origin}");
        assert_eq!(warm.exists(), waits, "{origin}: the cache of a newer chat");
    }
}
