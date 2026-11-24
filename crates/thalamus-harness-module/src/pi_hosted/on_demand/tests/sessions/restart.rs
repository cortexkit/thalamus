use super::*;
use crate::pi_hosted::supervise::{drain, recovering, start_with, Settings};

struct Restarted {
    runner: Arc<Runner>,
    host: Arc<PiHeadHost>,
    endpoint: Arc<Endpoint>,
}

impl Restarted {
    async fn new(rig: &SessionRig) -> Self {
        rig.halt.send_replace(Halt::Release);
        tokio::time::timeout(WAIT, rig.supervisor.settled())
            .await
            .unwrap();
        let endpoint = open_tests::restarted(&rig.fixture);
        let (runner, host) = open_tests::parts(&endpoint);
        runner.set_carry_containment(true);
        runner.seed_pi_session_files(&host).unwrap();
        recovering(&rig.layout.data, &host);
        Self {
            runner,
            host,
            endpoint,
        }
    }

    fn settings(&self, rig: &SessionRig) -> Settings {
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
            "session_id":"native-id", "pi_version":crate::pi_head::open::SUPPORTED_PI_VERSIONS[0], "outbox":1,
            "protocol_version":PROTOCOL_VERSION, "request_id":uuid::Uuid::new_v4(),
            "model":{"provider":"mock", "id":"stand-in", "context_window":10000,"max_output_tokens":1000},
        })).await;
        (status.as_u16(), reply)
    }
}

#[tokio::test]
async fn pi_session_restart_adopts_a_busy_holder_and_reopens_from_the_record() {
    let rig = SessionRig::new();
    let (first, pid, token) = rig.first_prompt().await;
    rig.journal_prompt(&first, false).await;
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
        crate::holder::protocol::OpState::Unknown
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
    let ended = if !was_live {
        Some(open_tests::run_end(&next.runner, &rig.binding, &run).await)
    } else {
        None
    };
    hosted.shutdown().await;
    assert!(
        !was_live,
        "startup kept Pi after a partially written stdin line"
    );
    assert!(!adopted);
    assert_eq!(ended.unwrap()["reason"], "host_stdin_broken");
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
    let end = open_tests::run_end(&next.runner, &rig.binding, &run).await;
    assert_eq!(end["state"], "interrupted", "{end}");
    assert_eq!(end["reason"], "runner_shutdown", "{end}");
}

#[tokio::test]
async fn pi_session_restart_without_survival_seals_the_run_and_wakes_on_the_same_file() {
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
    let end = open_tests::run_end(&next.runner, &rig.binding, &run).await;
    assert_eq!(end["state"], "interrupted", "{end}");
    assert_eq!(end["reason"], "runner_shutdown", "{end}");
    rig.runner = next.runner.clone();
    rig.host = next.host.clone();
    let mut send = rig.send(
        json!({"send_id":"next", "prompt":"wake on the same file"}),
        None,
    );
    let (second, pid, token) = rig.await_spawn(Some(first.id()), &mut send).await;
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
    tokio::time::timeout(WAIT, send)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    hosted.shutdown().await;
}
