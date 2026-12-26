//! Releasing a chat (llm-runner `session_retention`) on real Pi.
use super::media_only::{seeing_models, small_photo, upload};
use super::*;
use cortexkit_role_llm_runner::ops;

/// The files under `folder` whose bytes hold `text`.
fn files_holding(folder: &Path, text: &str) -> Vec<PathBuf> {
    let mut found = Vec::new();
    for entry in std::fs::read_dir(folder).into_iter().flatten().flatten() {
        let path = entry.path();
        // The extension folder links to the sources, which hold no chat.
        match entry.file_type() {
            Ok(kind) if kind.is_dir() => found.extend(files_holding(&path, text)),
            Ok(kind) if kind.is_file() => {
                let bytes = std::fs::read(&path).unwrap_or_default();
                if bytes
                    .windows(text.len())
                    .any(|window| window == text.as_bytes())
                {
                    found.push(path);
                }
            }
            _ => {}
        }
    }
    found
}

async fn call(
    runner: &crate::runner::Runner,
    owner: &crate::runner::Binding,
    method: &str,
    params: Value,
) -> Value {
    open_tests::call_as(runner, owner, method, params)
        .await
        .unwrap_or_else(|refusal| panic!("{method}: {refusal:?}"))
}

/// Asks one question on a fork of the head, and answers the file the extension keeps the
/// fork's base in, beside `journal`.
async fn fork_base(
    rig: &Rig,
    runner: &crate::runner::Runner,
    owner: &crate::runner::Binding,
    journal: &Path,
) -> PathBuf {
    let reference = owner.session_ref().unwrap();
    open_tests::allow_head_forks(&rig.f, &reference, "prefrontal-core");
    let fork = call(runner, owner, ops::SESSION_FORK_PREPARE, json!({})).await["fork_id"].clone();
    let answer = call(
        runner,
        owner,
        ops::SESSION_FORK_ASK,
        json!({"fork_id":fork, "ask_id":"ask", "question":"RELEASED_FORK_QUESTION"}),
    )
    .await;
    assert_eq!(answer["finish"], "end_turn", "{answer}");
    let base = journal.with_file_name(format!(".thalamus-{}.json", fork.as_str().unwrap()));
    assert!(base.is_file(), "the fork kept no base");
    base
}

/// An owner releases a chat, idle or in the middle of a turn. Its Pi goes, the chat is read
/// until Astrocyte is done with the journal, also across a module restart, and then neither
/// the store nor the module's folder holds anything of it: not the messages, not the photo
/// or its upload, not the fork's base, question or answer.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs --features test-support, the pinned Pi in PI_BIN, Node and python3"]
async fn real_pi_released_chat_leaves_nothing_whether_idle_or_running() {
    for running in [false, true] {
        let mut rig = rig_with_commit("012345678".into()).await;
        let (hosted, owner) =
            super::on_demand::start_sessions_with_models(&rig, seeing_models(rig.mock.1));
        let runner = open_tests::runner(&rig.f);
        let reference = owner.session_ref().unwrap();
        let sent = open_tests::went_out(
            &runner,
            &owner,
            &json!({"send_id":"first", "prompt":"RELEASED_CHAT_FIRST",
                "plan":open_tests::head_plan(false, false, false),
                "model":{"provider":"probe", "model":"probe"}}),
        )
        .await;
        assert_eq!(
            ended(&runner, &owner, &sent["run_id"], 60).await["state"],
            "completed"
        );
        let photo = upload(&runner, &owner, &small_photo()).await;
        let sent = open_tests::went_out(
            &runner,
            &owner,
            &json!({"send_id":"photo", "prompt":"RELEASED_CHAT_PHOTO",
                "content":[{"type":"upload", "upload_id":photo}]}),
        )
        .await;
        assert_eq!(
            ended(&runner, &owner, &sent["run_id"], 60).await["state"],
            "completed"
        );
        // One upload that no send names yet.
        upload(&runner, &owner, &small_photo()).await;
        let session = runner.session(&reference).unwrap().unwrap();
        let file = super::on_demand::journal(&session);
        let base = fork_base(&rig, &runner, &owner, &file).await;
        let pending = json!({"state":"pending"});
        if running {
            let held = json!({"send_id":"held", "prompt":"HOLD_TURN RELEASED_CHAT_HELD"});
            let turn = open_tests::went_out(&runner, &owner, &held).await;
            rig.requested("RELEASED_CHAT_HELD").await;
            assert_eq!(
                call(&runner, &owner, "session.release", json!({})).await,
                pending
            );
            assert!(!processes_naming(&file).is_empty(), "the turn was cut");
            open_tests::release_held_reply(rig.mock.1);
            let end = ended(&runner, &owner, &turn["run_id"], 60).await;
            assert_eq!(end["state"], "completed", "{end}");
        }
        assert_eq!(
            call(&runner, &owner, "session.release", json!({})).await,
            pending
        );
        until("the released Pi to stop", 60, &rig.stderr, || {
            processes_naming(&file).is_empty()
        })
        .await;
        let read = call(&runner, &owner, "session.read", json!({})).await;
        assert!(read.to_string().contains("RELEASED_CHAT_PHOTO"), "{read}");
        assert!(base.is_file());
        drop(runner);

        rig.go_away(hosted).await;
        rig.generation
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let hosted = super::on_demand_restart::boot(&rig);
        let runner = open_tests::runner(&rig.f);
        let supervisor = open_tests::host(&rig.f).session_supervisor().unwrap();
        supervisor.await_startup().await.unwrap();
        // The recovery at the start can come before the Pi supervisor and fail; the watcher
        // then tries again, as in a running module. The chat stays until its readers are done.
        let watcher = async {
            loop {
                runner.sweep().await;
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        };
        let read = tokio::select! {
            read = call(&runner, &owner, "session.read", json!({})) => read,
            () = watcher => unreachable!("the watcher never ends"),
        };
        assert!(read.to_string().contains("RELEASED_CHAT_PHOTO"), "{read}");
        assert!(file.is_file());

        assert_eq!(supervisor.readers_done_for_test(), 1);
        // The module erases it by itself; no caller asks again. A try from before the readers were
        // done is followed by the next one a minute later.
        let deadline = Instant::now() + Duration::from_secs(90);
        while !runner
            .cleanup_complete(&reference, &session.lineage)
            .unwrap()
        {
            assert!(
                Instant::now() < deadline,
                "the chat was never erased: {:?}\n{}\n{}",
                runner
                    .session(&reference)
                    .map(|session| session.map(|session| (
                        session.released,
                        session.expired_at,
                        session.parked
                    ))),
                std::fs::read_to_string(rig.data.join("pi/roots.json")).unwrap_or_default(),
                std::fs::read_to_string(rig.data.parent().unwrap().join("astrocyte/acks/pi.json"))
                    .unwrap_or_default()
            );
            runner.sweep().await;
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert_eq!(
            call(&runner, &owner, "session.release", json!({})).await,
            json!({"state":"absent"})
        );
        assert!(processes_naming(&file).is_empty());
        assert!(!file.parent().unwrap().exists());
        let digest = cortexkit_role_llm_runner::content_digest::sha256_hex(&small_photo());
        for left in [
            "RELEASED_CHAT_",
            "RELEASED_FORK_QUESTION",
            "PROBE_DONE",
            digest.as_str(),
        ] {
            assert_eq!(
                open_tests::tables_holding(&rig.f, left),
                Vec::<String>::new(),
                "{left}"
            );
            assert_eq!(
                files_holding(&rig.data, left),
                Vec::<PathBuf>::new(),
                "{left}"
            );
        }

        // The name is free: the next send starts a new chat under it.
        let sent = open_tests::went_out(
            &runner,
            &owner,
            &json!({"send_id":"anew", "prompt":"A_NEW_CHAT", "tools":[],
                "model":{"provider":"probe", "model":"probe"}}),
        )
        .await;
        assert_eq!(
            ended(&runner, &owner, &sent["run_id"], 60).await["state"],
            "completed"
        );
        let anew = runner.session(&reference).unwrap().unwrap();
        assert_ne!(anew.incarnation, session.incarnation);
        hosted.shutdown().await;
    }
}

/// A listed head's session file belongs to the person who listed it. Releasing the chat
/// erases what the module made for it, leaves the file byte for byte, and stops its Pi,
/// which stays stopped, also after a module restart, and is no fault. Once the owner adopts
/// the chat again, it starts as a new one that knows the old messages from the file.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs --features test-support, the pinned Pi in PI_BIN, Node and python3"]
async fn real_pi_released_listed_head_stays_stopped_until_it_is_adopted_again() {
    let mut rig = rig_with_commit("012345678".into()).await;
    let health = std::sync::Arc::new(crate::health::Health::default());
    let settings = |rig: &Rig| {
        let runner = open_tests::runner(&rig.f);
        let mut settings = rig.settings(open_tests::host(&rig.f));
        settings.health = Some(health.clone());
        settings.update = crate::pi_hosted::supervise::drain::Settings::new(
            std::sync::Arc::downgrade(&runner),
            Duration::from_secs(60),
        );
        settings
    };
    // The extension keeps a fork's base only in a folder no one else can read.
    std::fs::set_permissions(
        rig.session_file.parent().unwrap(),
        std::os::unix::fs::PermissionsExt::from_mode(0o700),
    )
    .unwrap();
    let hosted = start_with(settings(&rig));
    until("the hosted head to attach", 60, &rig.stderr, || {
        open_tests::attached(&rig.f, &rig.session)
    })
    .await;
    let runner = open_tests::runner(&rig.f);
    let core = rig.core();
    rig.adopt(&runner, false).await;
    let turn = json!({"send_id":"first", "prompt":"LISTED_CHAT_FIRST"});
    let sent = open_tests::went_out(&runner, &core, &turn).await;
    assert_eq!(
        ended(&runner, &core, &sent["run_id"], 60).await["state"],
        "completed"
    );
    let base = fork_base(&rig, &runner, &core, &rig.session_file).await;
    let old = runner.session(&rig.reference()).unwrap().unwrap();
    let journal = std::fs::read(&rig.session_file).unwrap();
    let listing = folder(&rig.data);
    let released = |rig: &Rig| {
        let (records, _) = read_records(&folder(&rig.data));
        crate::pi_hosted::released::saved(&folder(&rig.data), &records)
    };
    let before = health.report().0;

    assert_eq!(
        call(&runner, &core, "session.release", json!({})).await,
        json!({"state":"deleted"})
    );
    assert!(processes_naming(&rig.session_file).is_empty());
    assert!(!base.exists(), "the fork's base stayed beside the journal");
    assert_eq!(std::fs::read(&rig.session_file).unwrap(), journal);
    for left in ["LISTED_CHAT_FIRST", "RELEASED_FORK_QUESTION"] {
        assert_eq!(
            open_tests::tables_holding(&rig.f, left),
            Vec::<String>::new(),
            "{left}"
        );
    }
    let stays_stopped = async |rig: &Rig| {
        // Several looks at the listing: a head that may run starts at the first.
        for _ in 0..15 {
            tokio::time::sleep(Duration::from_millis(100)).await;
            assert!(processes_naming(&rig.session_file).is_empty());
        }
        assert_eq!(released(rig), ["demo"]);
    };
    stays_stopped(&rig).await;
    assert!(listing.join("demo.json").is_file(), "the listing is kept");
    let (status, _, metrics) = health.report();
    assert_eq!(status, before);
    assert!(health.host_error("pi-head:demo").is_none());
    assert!(metrics["released_pi_heads"]["demo"]
        .as_str()
        .is_some_and(|hint| hint.contains("pi-head remove")));
    let refused = open_tests::call_as(
        &runner,
        &core,
        "session.send",
        json!({"send_id":"second", "prompt":"never sent"}),
    )
    .await;
    assert!(refused.is_err(), "{refused:?}");
    drop(runner);

    rig.go_away(hosted).await;
    rig.generation
        .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    let hosted = start_with(settings(&rig));
    stays_stopped(&rig).await;

    let runner = open_tests::runner(&rig.f);
    let plan = open_tests::head_plan(false, false, false);
    let adopt = json!({"send_id":"adopt-again", "plan":plan,
        "retention_policy":{"keep":{"days":7}, "archive_after_days":0, "backup":false,
            "request_dumps":false}});
    let deadline = Instant::now() + Duration::from_secs(60);
    while let Err(refusal) =
        open_tests::call_as(&runner, &core, "session.adopt", adopt.clone()).await
    {
        assert_eq!(refusal.code, "transient", "{refusal:?}");
        assert!(Instant::now() < deadline, "the head never came back");
    }
    let anew = runner.session(&rig.reference()).unwrap().unwrap();
    assert_ne!(anew.incarnation, old.incarnation);
    assert!(anew.head && anew.expired_at.is_none() && !anew.awaiting_adopt);
    let sent = open_tests::went_out(
        &runner,
        &core,
        &json!({"send_id":"third", "prompt":"LISTED_CHAT_AGAIN"}),
    )
    .await;
    assert_eq!(
        ended(&runner, &core, &sent["run_id"], 60).await["state"],
        "completed"
    );
    let read = call(&runner, &core, "session.read", json!({})).await;
    for words in ["LISTED_CHAT_FIRST", "LISTED_CHAT_AGAIN"] {
        assert!(read.to_string().contains(words), "{read}");
    }
    until("the head to be named no more", 10, &rig.stderr, || {
        released(&rig).is_empty()
    })
    .await;
    let head = call(&runner, &core, "session.head", json!({})).await;
    assert_eq!(
        head["retention_policy"]["keep"],
        json!({"days":7}),
        "{head}"
    );
    hosted.shutdown().await;
}
