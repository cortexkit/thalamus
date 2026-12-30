use super::*;
use crate::pi_hosted::supervise::{drain, recovering, start_with, Settings};
use crate::sqlite_integer::read_u64;

pub(super) struct Restarted {
    pub(super) runner: Arc<Runner>,
    pub(super) host: Arc<PiHeadHost>,
    endpoint: Arc<Endpoint>,
}

impl Restarted {
    pub(super) async fn new(rig: &SessionRig) -> Self {
        let held: Vec<_> = rig.supervisor.generations();
        let held = held.iter().filter(|held| held.is_active());
        let held: Vec<_> = held.map(|held| held.id().to_owned()).collect();
        rig.halt.send_replace(Halt::Release);
        tokio::time::timeout(WAIT, rig.supervisor.settled())
            .await
            .unwrap();
        let host = &rig.supervisor.settings.host;
        assert!(held.iter().all(|held| host.left_to_next(held)));
        let endpoint = open_tests::restarted(&rig.fixture);
        let (runner, host) = open_tests::parts(&endpoint);
        runner.set_carry_containment(true);
        runner.seed_pi_session_files(host.as_ref()).unwrap();
        recovering(&rig.layout.data, &host);
        Self {
            runner,
            host,
            endpoint,
        }
    }

    pub(super) fn settings(&self, rig: &SessionRig) -> Settings {
        let old = &rig.supervisor.settings;
        let mut next = settings(&rig.layout, &old.home, old.commit.as_deref());
        next.secrets = old.secrets.clone();
        next.generation = old.generation + 1;
        next.host = self.host.clone();
        next.endpoint = Some(Arc::downgrade(&self.endpoint));
        next.update = drain::Settings::new(Arc::downgrade(&self.runner), Duration::from_secs(60));
        next
    }

    async fn open(&self, generation: &Generation, launch: &str) -> (u16, Value) {
        let (status, reply) = self.endpoint.exchange_held(generation.id(), PI_OPEN, json!({
            "launch":launch, "session_file":generation.request.paths.session_file, "cwd":generation.working_dir,
            "session_id":"native-id", "pi_version":crate::harness_versions::OLDEST_PI, "outbox":1,
            "protocol_version":PROTOCOL_VERSION, "request_id":uuid::Uuid::new_v4(),
            "model":{"provider":"mock", "id":"stand-in", "context_window":10000,"max_output_tokens":1000},
        })).await;
        (status.as_u16(), reply)
    }
}

fn append_reply(generation: &Generation, mid: &str, parent: &str, stop: &str, content: Value) {
    append_message(
        generation,
        mid,
        parent,
        json!({"role":"assistant", "content":content,
        "stopReason":stop, "provider":"mock", "model":"stand-in"}),
    );
}

fn append_message(generation: &Generation, mid: &str, parent: &str, mut message: Value) {
    use std::io::Write;

    let at = crate::now().0;
    let timestamp = crate::runner::store::entry_codec::pi::timestamp(at);
    message["timestamp"] = json!(at);
    let reply = json!({"type":"message", "id":mid, "parentId":parent, "timestamp":timestamp,
        "message":message});
    let mut journal = std::fs::OpenOptions::new()
        .append(true)
        .open(&generation.request.paths.session_file)
        .unwrap();
    writeln!(journal, "{reply}").unwrap();
}

#[tokio::test]
async fn pi_session_restart_does_not_launch_a_completed_worker_without_its_holder() {
    use rusqlite::params;

    let mut rig = SessionRig::new();
    let (first, pid, _) = rig.first_prompt().await;
    rig.journal_prompt(&first, false).await;
    let mids = ["03e8fc50", "5ebcd78c", "61020816", "9745049d"];
    let mut parent = "user";
    for mid in mids {
        append_reply(&first, mid, parent, "toolUse", json!([]));
        parent = mid;
    }
    append_reply(
        &first,
        "final",
        parent,
        "stop",
        json!([{"type":"text","text":"done"}]),
    );
    rig.fixture
        .endpoint
        .take_in(&rig.reference, false)
        .await
        .unwrap();
    rig.runner.host_reported(&rig.reference).await;
    let run = rig.status("first").await["run_id"].clone();
    assert_eq!(
        open_tests::run_end(&rig.runner, &rig.binding, &run).await["state"],
        "completed"
    );
    assert_eq!(rig.status("first").await["delivered"]["as"], "turn");

    let db = open_tests::sqlite(&rig.fixture);
    db.with_conn(|tx| {
        // An accepted send with a final tool-result delivery must not block parking.
        tx.execute(
            "INSERT INTO harness_runner_send(session_ref,send_id,seq,record)
             SELECT session_ref,'clock-note',seq+1,json_set(record,'$.send_id','clock-note',
                '$.sender','magic-context','$.delivery','tool_result','$.delivered',json(?2),
                '$.delivery_id','clock-note-delivery','$.first',json('false'))
             FROM harness_runner_send WHERE session_ref=?1 AND send_id='first'",
            params![rig.reference, json!({"as":"step", "ref":"call-2", "call_key":"61020816/call-2"}).to_string()],
        )?;
        for (i, (mid, position, name)) in [
            (mids[0], 0, "bash"), (mids[1], 0, "write"), (mids[2], 0, "read"),
            (mids[2], 1, "bash"), (mids[3], 0, "submit_result"),
        ].into_iter().enumerate() {
            let call_id = format!("call-{i}");
            tx.execute(
                "INSERT INTO harness_runner_live_call(session_ref,run_id,native_mid,position,tool_call_id,record)
                 VALUES (?1,?2,?3,?4,?5,?6)",
                params![rig.reference, run.as_str().unwrap(), mid, position, call_id,
                    json!({"tool_call_id":call_id,"name":name,"arguments":{},"outcome":"indeterminate","ordinal":i+2,"position":position}).to_string()],
            )?;
        }
        Ok(())
    }).unwrap();
    rig.close().await;
    assert!(!alive(pid));
    let holder = record::record_path(
        &thalamus_holder::holders_dir(&rig.layout.data),
        &first.request.paths.host_id,
    );
    if holder.exists() {
        std::fs::remove_file(&holder).unwrap();
    }
    assert!(!rig.runner.session(&rig.reference).unwrap().unwrap().parked);

    let next = Restarted::new(&rig).await;
    next.runner.set_carry_containment(false);
    let hosted = start_with(next.settings(&rig));
    rig.supervisor = next.host.session_supervisor().unwrap();
    rig.supervisor.await_startup().await.unwrap();
    let recovered_without_launch = tokio::select! {
        _ = rig.spawned(Some(first.id())) => false,
        result = next.runner.recover() => { result.unwrap(); true }
    };
    hosted.shutdown().await;
    assert!(
        recovered_without_launch,
        "startup launched a replacement Pi for a completed worker"
    );
    let session = next.runner.session(&rig.reference).unwrap().unwrap();
    assert!(session.parked);
    assert_eq!(session.launches, 1);
    let count: u64 = db
        .with_read(|conn| {
            conn.query_row(
                "SELECT count(*) FROM harness_runner_live_call WHERE session_ref=?1",
                [&rig.reference],
                |r| read_u64(r, 0),
            )
        })
        .unwrap();
    assert_eq!(count, 0);
    assert_eq!(
        open_tests::run_end(&next.runner, &rig.binding, &run).await["state"],
        "completed"
    );
}

#[tokio::test]
async fn pi_session_restart_parks_adopted_worker_after_late_tool_controls() {
    use crate::bridge::shim_v4::EventBatch;

    let rig = SessionRig::new();
    let (first, pid, token) = rig.first_prompt().await;
    rig.journal_prompt(&first, false).await;
    let run = rig.status("first").await["run_id"].clone();
    let next = Restarted::new(&rig).await;
    let hosted = start_with(next.settings(&rig));
    let supervisor = next.host.session_supervisor().unwrap();
    supervisor.await_startup().await.unwrap();
    let (status, opened) = next.open(&first, &token).await;
    assert_eq!(status, 200, "{opened}");
    assert_ne!(opened["accepted"], false, "{opened}");

    let mid = "03e8fc50";
    append_reply(
        &first,
        mid,
        "user",
        "toolUse",
        json!([
            {"type":"toolCall","id":"call-0","name":"read","arguments":{}}
        ]),
    );
    next.endpoint.take_in(&rig.reference, false).await.unwrap();
    assert_eq!(
        next.runner
            .run_origin(&rig.reference, run.as_str().unwrap())
            .unwrap()
            .1,
        "active"
    );
    next.runner
        .ingest_events(
            &rig.reference,
            EventBatch {
                batch: vec![
                    json!({"kind":"control","event":{"type":"tool_started","mid":mid,
                "tool_call_id":"call-0","name":"read","arguments":{}}}),
                    json!({"kind":"control","event":{"type":"tool_finished","mid":mid,
                "tool_call_id":"call-0","outcome":"ok"}}),
                ],
                gap: false,
            },
        )
        .await
        .unwrap();
    append_message(
        &first,
        "result",
        mid,
        json!({"role":"toolResult", "toolCallId":"call-0",
        "toolName":"read", "isError":false, "content":[{"type":"text","text":"ok"}]}),
    );
    append_reply(
        &first,
        "final",
        "result",
        "stop",
        json!([{"type":"text","text":"done"}]),
    );
    next.endpoint.take_in(&rig.reference, false).await.unwrap();
    next.runner.host_reported(&rig.reference).await;
    let end = open_tests::run_end(&next.runner, &rig.binding, &run).await;
    assert_eq!(end["state"], "completed", "{end}");

    supervisor.park_idle(Duration::from_secs(60)).await;
    assert!(alive(pid), "the adopted Pi stopped before its idle delay");
    supervisor.park_idle(Duration::ZERO).await;
    let parked_by_idle = next.runner.session(&rig.reference).unwrap().unwrap().parked;
    let stopped_by_idle = !alive(pid);
    hosted.shutdown().await;
    assert!(
        parked_by_idle && stopped_by_idle,
        "late tool controls kept the adopted worker from parking"
    );
}

#[tokio::test]
async fn pi_session_restart_adopts_a_busy_holder_and_reopens_from_the_record() {
    adopts_a_busy_holder(false).await;
}

/// The chat of an agent, which `harness.host_start` made, is carried as any other.
#[tokio::test]
async fn pi_session_restart_adopts_the_busy_holder_of_an_agents_chat() {
    adopts_a_busy_holder(true).await;
}

async fn adopts_a_busy_holder(head: bool) {
    let rig = SessionRig::new();
    let (first, pid, token) = rig.first_prompt().await;
    rig.journal_prompt(&first, false).await;
    if head {
        open_tests::made_by_host_start(&rig.fixture, &rig.runner, &rig.reference);
    }
    let run = rig.status("first").await["run_id"].clone();
    assert_eq!(
        rig.runner
            .run_origin(&rig.reference, run.as_str().unwrap())
            .unwrap()
            .1,
        "active"
    );
    let next = Restarted::new(&rig).await;
    let before = next.runner.session(&rig.reference).unwrap().unwrap();
    let plan_calls = open_tests::listed_plan_calls(&rig.fixture);
    use thalamus_harness::process_identity::{signal_process, ProcessIdentity};
    struct Resume(ProcessIdentity);
    impl Drop for Resume {
        fn drop(&mut self) {
            let _ = signal_process(&self.0, libc::SIGCONT);
        }
    }
    let holder = first.holder.get().unwrap();
    assert_eq!(holder.pi.as_ref().unwrap().head, before.key);
    let identity = holder.holder.identity.clone();
    assert!(signal_process(&identity, libc::SIGSTOP).unwrap());
    let resume = Resume(identity);

    let hosted = start_with(next.settings(&rig));
    let launch = next.host.launch(&before.key, &before.launch, None);
    tokio::pin!(launch);
    assert!(futures_util::poll!(&mut launch).is_pending());
    assert_eq!(
        next.open(&first, &token).await,
        (503, json!({"error":"recovering"}))
    );
    assert!(alive(pid));
    assert!(next.host.session_generation(first.id()).is_none());
    assert!(first.request.paths.launch_dir.is_dir());
    drop(resume);

    next.host
        .session_supervisor()
        .unwrap()
        .await_startup()
        .await
        .unwrap();
    assert!(alive(pid));
    let Err(refused) = launch.await else {
        panic!("Pi has not reopened yet");
    };
    assert_eq!(refused["error"], "resume_unsupported");
    let adopted = next
        .host
        .session_generation(first.id())
        .expect("the held generation was adopted");
    assert_eq!(
        adopted.request.paths.session_file,
        first.request.paths.session_file
    );
    assert_eq!(adopted.request.launch.open_id, before.launch.open_id);
    let (status, opened) = next.open(&first, &token).await;
    assert_eq!(status, 200, "{opened}");
    assert_ne!(opened["accepted"], false, "{opened}");
    assert!(
        adopted.is_active(),
        "reopen returned before adoption completed"
    );
    assert_eq!(opened["lineage"], before.lineage);
    assert_eq!(open_tests::listed_plan_calls(&rig.fixture), plan_calls);
    let after = next.runner.session(&rig.reference).unwrap().unwrap();
    assert_eq!(before.incarnation, after.incarnation);
    assert_eq!(before.launches, after.launches);
    assert_eq!(
        rig.rpc(&first, pid)
            .lines()
            .filter(|line| line.contains("\"type\":\"prompt\""))
            .count(),
        1
    );
    assert_eq!(
        std::fs::read_dir(&first.working_dir)
            .unwrap()
            .filter_map(Result::ok)
            .filter(|entry| entry.file_name().to_string_lossy().starts_with("pi-"))
            .count(),
        1
    );

    let journal = &adopted.request.paths.session_file;
    let prefix = std::fs::read(journal).unwrap();
    write_journal_prompt(&adopted, true);
    assert!(std::fs::read(journal).unwrap().starts_with(&prefix));
    next.endpoint.take_in(&rig.reference, false).await.unwrap();
    next.runner.host_reported(&rig.reference).await;
    let end = open_tests::run_end(&next.runner, &rig.binding, &run).await;
    assert_eq!(end["state"], "completed", "{end}");
    hosted.shutdown().await;
}

#[tokio::test]
async fn pi_startup_revisits_an_unreadable_directory_without_stopping_a_busy_holder() {
    use crate::runner::host::HeldClassification;
    use std::{fs, os::unix::fs::symlink};

    let rig = SessionRig::new();
    let (first, pid, token) = rig.first_prompt().await;
    rig.journal_prompt(&first, false).await;
    let run = rig.status("first").await["run_id"].clone();
    let next = Restarted::new(&rig).await;
    let before = next.runner.session(&rig.reference).unwrap().unwrap();
    let folder = first.request.paths.session_file.parent().unwrap();
    let saved = folder.with_extension("saved");
    fs::rename(folder, &saved).unwrap();
    // A symlink loop is unreadable even for a test process with elevated privileges.
    symlink(folder, folder).unwrap();

    let mut settings = next.settings(&rig);
    settings.reask = Duration::from_secs(60);
    let hosted = start_with(settings);
    let supervisor = next.host.session_supervisor().unwrap();
    tokio::time::timeout(WAIT, supervisor.await_startup())
        .await
        .unwrap()
        .unwrap();
    assert!(
        alive(pid),
        "an unreadable path does not make a working holder idle"
    );
    assert_eq!(
        next.host.held_classification(&before.key),
        HeldClassification::Unknown
    );
    assert_eq!(
        next.runner
            .run_origin(&rig.reference, run.as_str().unwrap())
            .unwrap()
            .1,
        "active"
    );
    assert!(next.host.session_generation(first.id()).is_none());

    tokio::time::pause();
    tokio::task::yield_now().await;
    fs::remove_file(folder).unwrap();
    fs::rename(saved, folder).unwrap();
    tokio::time::advance(Duration::from_secs(60)).await;
    tokio::time::resume();
    let adopted = until(|| next.host.session_generation(first.id())).await;
    assert!(alive(pid));
    assert_eq!(next.open(&adopted, &token).await.0, 200);
    assert!(adopted.is_active());
    write_journal_prompt(&adopted, true);
    next.endpoint.take_in(&rig.reference, false).await.unwrap();
    next.runner.host_reported(&rig.reference).await;
    let ended = open_tests::run_end(&next.runner, &rig.binding, &run).await;
    assert_eq!(ended["state"], "completed", "{ended}");
    hosted.shutdown().await;
}

#[tokio::test]
async fn pi_session_restart_stops_a_holder_with_a_partially_written_stdin_line() {
    let rig = SessionRig::new();
    pi_that_closes_stdin_mid_line(&rig);
    let (first, pid, _) = rig.first_prompt().await;
    rig.journal_prompt(&first, false).await;
    let run = rig.status("first").await["run_id"].clone();
    let rpc = ready_to_break_stdin(&first).await;
    // A direct keyed holder write leaves the unknown op for handover without
    // also notifying the old supervisor's ordinary RPC writer.
    let op = "partly-written-at-handover";
    assert!(rpc.replay_call(op, long_stdin_line()).await.is_err());
    assert_eq!(
        rpc.replay_op(op).await.unwrap().unwrap().state,
        thalamus_holder::protocol::OpState::Unknown
    );
    let next = Restarted::new(&rig).await;
    let hosted = start_with(next.settings(&rig));
    next.host
        .session_supervisor()
        .unwrap()
        .await_startup()
        .await
        .unwrap();
    let was_live = alive(pid);
    let adopted = next.host.session_generation(first.id()).is_some();
    assert!(
        !was_live,
        "startup kept Pi after a partially written stdin line"
    );
    assert!(!adopted);
    expect_pi_restart_wait(&open_tests::run_end(&next.runner, &rig.binding, &run).await);
    hosted.shutdown().await;
}

#[tokio::test]
async fn pi_session_restart_opens_admission_while_a_previous_chat_is_frozen() {
    use rusqlite::params;

    for left in [true, false] {
        let rig = SessionRig::new();
        let (first, pid, _) = rig.first_prompt().await;
        rig.journal_prompt(&first, true).await;
        let run = rig.status("first").await["run_id"].clone();
        assert_eq!(
            open_tests::run_end(&rig.runner, &rig.binding, &run).await["state"],
            "completed"
        );
        let db = open_tests::sqlite(&rig.fixture);
        db.with_conn_fenced(|tx| {
            // A switch keeps its source frozen even after departure. The mark
            // is on the sealed move, not the computer-to-computer cut.
            tx.execute("INSERT INTO runner_move_cut VALUES ('a-switch','[]','none')", [])?;
            tx.execute("INSERT INTO runner_move_freeze VALUES (?1,'a-switch',?2,'native-id')", params![rig.reference, rig.binding.identity.session])?;
            tx.execute("INSERT INTO harness_runner_sealed_move(cut_id,move_id,source,left_at) VALUES ('a-switch','one',?1,?2)", params![rig.reference, left.then_some(1)])?;
            Ok(())
        }).unwrap();
        let next = Restarted::new(&rig).await;
        assert!(next.runner.is_held(&rig.reference));
        assert_eq!(next.runner.has_left(&rig.reference), left);
        let mut settings = next.settings(&rig);
        settings.reask = Duration::from_millis(100);
        let hosted = start_with(settings);
        let supervisor = next.host.session_supervisor().unwrap();
        tokio::time::timeout(WAIT, supervisor.await_startup())
            .await
            .unwrap()
            .unwrap();
        assert!(!alive(pid));
        assert!(!next.runner.session(&rig.reference).unwrap().unwrap().parked);
        let reserved = || {
            supervisor
                .room
                .lock()
                .unwrap()
                .settling
                .contains(&first.request.key)
        };
        assert_eq!(reserved(), !left);
        let record = thalamus_holder::record::record_path(
            &thalamus_holder::holders_dir(supervisor.data()),
            &first.request.paths.host_id,
        );
        assert_eq!(record.exists(), !left);
        if !left {
            db.with_conn_fenced(|tx| {
                tx.execute(
                    "UPDATE harness_runner_sealed_move SET left_at=2 WHERE cut_id='a-switch'",
                    [],
                )
            })
            .unwrap();
            until(|| (!reserved()).then_some(())).await;
            assert!(!record.exists());
        }
        assert!(!next.runner.session(&rig.reference).unwrap().unwrap().parked);
        hosted.shutdown().await;
    }
}

#[tokio::test]
async fn pi_session_restart_stops_idle_holder_and_sweeps_only_orphan_launch_folders() {
    let rig = SessionRig::new();
    let (first, pid, _) = rig.first_prompt().await;
    rig.journal_prompt(&first, true).await;
    let run = rig.status("first").await["run_id"].clone();
    assert_eq!(
        open_tests::run_end(&rig.runner, &rig.binding, &run).await["state"],
        "completed"
    );
    let next = Restarted::new(&rig).await;
    let orphan = first
        .request
        .paths
        .launch_dir
        .with_file_name(crate::pi_head::launch_hash("unowned"));
    std::fs::create_dir(&orphan).unwrap();
    let hosted = start_with(next.settings(&rig));
    next.host
        .session_supervisor()
        .unwrap()
        .await_startup()
        .await
        .unwrap();
    assert!(!alive(pid), "the idle holder survived startup");
    let parked = next.runner.session(&rig.reference).unwrap().unwrap();
    assert!(parked.parked && parked.host.is_none());
    assert!(first.request.paths.launch_dir.is_dir());
    assert!(!orphan.exists());
    hosted.shutdown().await;
}

/// An undo or a damaged store puts back a copy from before the chat began. The chat's words are
/// only in its folder then, so it isn't cleared away, however long ago its bills were read.
#[tokio::test]
async fn pi_session_restart_keeps_the_folder_of_a_chat_that_an_older_store_does_not_name() {
    let mut rig = SessionRig::new();
    let (first, pid, _) = rig.first_prompt().await;
    rig.journal_prompt(&first, true).await;
    rig.close().await;
    assert!(!alive(pid));
    let forget = |conn: &rusqlite::Connection| {
        let chat = [&rig.reference];
        conn.execute(
            "DELETE FROM harness_runner_session WHERE session_ref=?1",
            chat,
        )
    };
    let forgotten = open_tests::sqlite(&rig.fixture).with_conn(forget).unwrap();
    assert_eq!(forgotten, 1);

    let next = Restarted::new(&rig).await;
    let hosted = start_with(next.settings(&rig));
    rig.supervisor = next.host.session_supervisor().unwrap();
    rig.supervisor.await_startup().await.unwrap();
    assert_eq!(
        rig.supervisor.readers_done_for_test(),
        0,
        "the chat counts as over"
    );
    rig.supervisor.maintain_billing();
    let journal = std::fs::read_to_string(&first.request.paths.session_file).unwrap();
    assert!(journal.contains("first prompt"), "{journal}");
    hosted.shutdown().await;
}

#[tokio::test]
async fn pi_session_restart_without_hosted_heads_stops_busy_holders_and_parks_their_sessions() {
    let rig = SessionRig::new();
    let (first, pid, _) = rig.first_prompt().await;
    rig.journal_prompt(&first, false).await;
    let run = rig.status("first").await["run_id"].clone();
    let next = Restarted::new(&rig).await;
    let settings = next.settings(&rig);
    std::fs::write(
        rig.layout.data.join("config.json"),
        r#"{"format":2,"pi":{}}"#,
    )
    .unwrap();
    let config = crate::config::tests::at(&rig.layout.data);
    crate::wire::disabled_hosts::stop(
        &rig.layout.data,
        &config,
        &settings.compat,
        settings.generation,
        &settings.secrets,
        &next.runner,
        &crate::health::Health::default(),
    )
    .await;
    assert!(
        !alive(pid),
        "the held Pi survived after hosted_heads was disabled"
    );
    let parked = next.runner.session(&rig.reference).unwrap().unwrap();
    assert!(parked.parked && parked.host.is_none());
    expect_pi_restart_wait(&open_tests::run_end(&next.runner, &rig.binding, &run).await);
}

#[tokio::test]
async fn pi_session_recovery_settles_a_run_when_its_working_directory_is_gone() {
    for replace_with_file in [false, true] {
        let rig = SessionRig::new();
        let (first, pid, _) = rig.first_prompt().await;
        rig.journal_prompt(&first, false).await;
        let run = rig.status("first").await["run_id"].clone();
        rig.runner.shutdown().await.unwrap();
        rig.close().await;
        assert!(!alive(pid));

        let cwd = &first.working_dir;
        std::fs::remove_dir_all(cwd).unwrap();
        if replace_with_file {
            std::fs::write(cwd, "not a directory").unwrap();
        }
        let next = Restarted::new(&rig).await;
        next.runner.set_carry_containment(false);
        let hosted = start_with(next.settings(&rig));
        next.runner.recover().await.unwrap();

        let parked = next.runner.session(&rig.reference).unwrap().unwrap();
        assert_eq!(
            parked.relaunch_failure.as_deref(),
            Some("invalid_working_directory"),
            "the failed relaunch must be recorded instead of deferred: {}",
            next.runner.recovery_status(),
        );
        assert!(parked.parked && parked.ended_reason.is_none() && parked.expired_at.is_none());
        assert_eq!(next.runner.recovery_status()["pending"], json!([]));
        let end = open_tests::run_end(&next.runner, &rig.binding, &run).await;
        assert_eq!(end["state"], "interrupted", "{end}");
        assert_eq!(end["reason"], "runner_crash", "{end}");

        // The watcher must not relaunch the session even if the directory returns.
        if replace_with_file {
            std::fs::remove_file(cwd).unwrap();
        }
        std::fs::create_dir(cwd).unwrap();
        next.runner.sweep().await;
        next.runner.recover().await.unwrap();
        assert_eq!(next.runner.recovery_status()["pending"], json!([]));
        let stored = next.runner.session(&rig.reference).unwrap().unwrap();
        assert_eq!(stored.launches, parked.launches);
        assert_eq!(stored.relaunch_failure, parked.relaunch_failure);
        hosted.shutdown().await;
    }
}

#[tokio::test]
async fn pi_session_restart_without_survival_resumes_the_run_on_the_same_file() {
    let mut rig = SessionRig::new();
    let (first, pid, _) = rig.first_prompt().await;
    rig.journal_prompt(&first, false).await;
    let run = rig.status("first").await["run_id"].clone();
    rig.runner.shutdown().await.unwrap();
    rig.close().await;
    assert!(!alive(pid));
    let next = Restarted::new(&rig).await;
    next.runner.set_carry_containment(false);
    let hosted = start_with(next.settings(&rig));
    rig.supervisor = next.host.session_supervisor().unwrap();
    rig.supervisor.await_startup().await.unwrap();
    expect_pi_restart_wait(&open_tests::run_end(&next.runner, &rig.binding, &run).await);
    let watcher = next.runner.spawn_watcher();
    let (second, pid, token) = rig.spawned(Some(first.id())).await;
    assert!(alive(pid));
    assert_eq!(
        second.request.paths.session_file,
        first.request.paths.session_file
    );
    let (status, opened) = next.open(&second, &token).await;
    assert_eq!(status, 200, "{opened}");
    assert_ne!(opened["accepted"], false, "{opened}");
    let (status, watch) = next.endpoint.exchange_held(second.id(), WATCH, json!({
        "session_id":"native-id", "protocol_version":PROTOCOL_VERSION,
        "request_id":uuid::Uuid::new_v4(), "after_seq":0, "session_token":opened["session_token"],
        "tool_order":{"generation":opened["surface_generation"],"names":[]},
    })).await;
    assert_eq!(status.as_u16(), 503, "{watch}");
    let trigger = rig.resume_trigger(&second, pid).await;
    Box::pin(finish_resumed_prompt(
        &second,
        &next.endpoint,
        &next.runner,
        &rig.reference,
        &opened["session_token"],
        &trigger,
    ))
    .await;
    let end = open_tests::run_end(&next.runner, &rig.binding, &run).await;
    assert_eq!(end["state"], "completed", "{end}");
    watcher.abort();
    assert!(watcher.await.unwrap_err().is_cancelled());
    hosted.shutdown().await;
}
