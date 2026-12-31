use super::*;
use crate::runner::SessionRecord;
use crate::StoreAssembly;
use std::sync::Arc;

mod run_limits;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs Pi in PI_BIN, Node and python3; loopback stand-in model"]
async fn real_pi_fork_changing_effort_finishes_before_the_head_is_parked() {
    use crate::runner::fork::effort::RecordedModel;
    use cortexkit_role_llm_runner::ops;

    let rig = rig_with_capture("012345678".into(), None, true).await;
    let (hosted, owner) = start_sessions(&rig);
    let host = open_tests::host(&rig.f);
    host.fork_flights().set_effort_models(vec![RecordedModel {
        host: crate::pi_head::HARNESS,
        provider: "probe",
        model: "probe-think",
        requires_adaptive: true,
    }]);
    let runner = open_tests::runner(&rig.f);
    let sent = open_tests::went_out(
        &runner,
        &owner,
        &json!({"send_id":"head", "prompt":"FORK_HEAD_MESSAGE",
            "plan":open_tests::head_plan(false, false, false),
            "model":{"provider":"probe", "model":"probe-think", "variant":"high"}}),
    )
    .await;
    let end = ended(&runner, &owner, &sent["run_id"], 30).await;
    assert_eq!(end["state"], "completed", "{end}");
    let reference = owner.session_ref().unwrap();
    open_tests::allow_head_forks(&rig.f, &reference, "prefrontal-core");
    let fork = open_tests::call_as(&runner, &owner, ops::SESSION_FORK_PREPARE, json!({}))
        .await
        .unwrap();
    let ask = |effort, question| {
        open_tests::call_as(
            &runner,
            &owner,
            ops::SESSION_FORK_ASK,
            json!({"fork_id":fork["fork_id"], "ask_id":effort, "effort":effort, "question":question}),
        )
    };
    let first = tokio::time::timeout(Duration::from_secs(30), ask("low", "FIRST_FORK_QUESTION"))
        .await
        .expect("the low-effort ask should finish")
        .unwrap();
    assert_eq!(first["finish"], "end_turn", "{first}");
    let original_pi = pi_identity(&rig, &runner.session(&reference).unwrap().unwrap());

    let question = "HOLD_TURN SECOND_FORK_QUESTION";
    let second = ask("medium", question);
    tokio::pin!(second);
    tokio::select! {
        () = rig.requested(question) => {},
        reply = &mut second => panic!("the second ask finished without reaching the model: {reply:?}"),
    }
    let supervisor = host.session_supervisor().unwrap();
    supervisor.park_idle(Duration::ZERO).await;
    let during_ask = runner.session(&reference).unwrap().unwrap();
    open_tests::release_held_reply(rig.mock.1);
    assert!(!during_ask.parked, "an active fork must keep its Pi live");
    assert_eq!(pi_identity(&rig, &during_ask), original_pi);
    let second = tokio::time::timeout(Duration::from_secs(30), second)
        .await
        .expect("the medium-effort ask should finish after the model release")
        .unwrap();
    assert_eq!(second["finish"], "end_turn", "{second}");
    assert_eq!(second["answer"], "PROBE_DONE", "{second}");
    let handoffs = host.fork_flights().take_effort_handoffs();
    assert_eq!(handoffs.len(), 2, "{handoffs:?}");
    assert_eq!(handoffs[0]["effort"], "low");
    assert_eq!(handoffs[1]["effort"], "medium");

    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        supervisor.park_idle(Duration::ZERO).await;
        if runner.session(&reference).unwrap().unwrap().parked {
            break;
        }
        assert!(Instant::now() < deadline, "Pi did not park after the fork");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    hosted.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs Pi in PI_BIN, Node and python3; loopback stand-in model"]
async fn real_pi_fork_keeps_its_base_bytes_after_idle_stop() {
    use cortexkit_role_llm_runner::ops;

    let rig = rig_with_capture("012345678".into(), None, true).await;
    let (hosted, owner) = start_sessions(&rig);
    let before_head = open_tests::captures(rig.mock.1).len();
    let runner = open_tests::runner(&rig.f);
    let reference = owner.session_ref().unwrap();
    let sent = open_tests::went_out(
        &runner,
        &owner,
        &json!({"send_id":"head", "prompt":"FORK_HEAD_MESSAGE",
            "plan":open_tests::head_plan(false, false, false),
            "model":{"provider":"probe", "model":"probe"}}),
    )
    .await;
    let end = ended(&runner, &owner, &sent["run_id"], 30).await;
    assert_eq!(end["state"], "completed", "{end}");
    open_tests::allow_head_forks(&rig.f, &reference, "prefrontal-core");
    let prepare = || open_tests::call_as(&runner, &owner, ops::SESSION_FORK_PREPARE, json!({}));
    let taken = prepare().await.unwrap()["fork_id"].clone();
    let not_asked = prepare().await.unwrap()["fork_id"].clone();
    let ask = |fork: &Value, id, question| {
        open_tests::call_as(
            &runner,
            &owner,
            ops::SESSION_FORK_ASK,
            json!({"fork_id":fork,"ask_id":id,"question":question}),
        )
    };
    let first = ask(&taken, "first", "FIRST_FORK_QUESTION").await.unwrap();
    assert_eq!(first["finish"], "end_turn", "{first}");
    let session = runner.session(&reference).unwrap().unwrap();
    let first_pi = pi_identity(&rig, &session);
    let path = journal(&session);
    let base =
        |fork: &Value| path.with_file_name(format!(".thalamus-{}.json", fork.as_str().unwrap()));
    let host = open_tests::host(&rig.f);
    let supervisor = host.session_supervisor().unwrap();
    let park = || async {
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            supervisor.park_idle(Duration::ZERO).await;
            if runner.session(&reference).unwrap().unwrap().parked {
                break;
            }
            assert!(Instant::now() < deadline, "Pi did not become parkable");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    };
    park().await;
    assert_ne!(
        read_identity(first_pi.pid).unwrap().as_ref(),
        Some(&first_pi)
    );
    let second = ask(&taken, "second", "SECOND_FORK_QUESTION").await.unwrap();
    assert_eq!(second["finish"], "end_turn", "{second}");
    let resumed = runner.session(&reference).unwrap().unwrap();
    assert_ne!(pi_identity(&rig, &resumed), first_pi);
    assert_eq!(journal(&resumed), path);
    assert_eq!(resumed.launch.native_id, session.launch.native_id);

    let fresh = ask(&not_asked, "fresh", "REBUILT_FORK_QUESTION")
        .await
        .unwrap();
    assert_eq!(fresh["finish"], "end_turn", "{fresh}");
    let captures = open_tests::captures(rig.mock.1).split_off(before_head);
    assert_eq!(captures.len(), 4, "{captures:?}");
    let prefix = |index: usize, first_question| {
        captures[index]["raw_body"]
            .as_str()
            .unwrap()
            .split_once("\"messages\":")
            .unwrap()
            .1
            .split_once(first_question)
            .unwrap()
            .0
    };
    let original = prefix(1, "FIRST_FORK_QUESTION");
    assert!(original.contains("FORK_HEAD_MESSAGE") && original.contains("PROBE_DONE"));
    assert_eq!(
        original,
        prefix(2, "FIRST_FORK_QUESTION"),
        "resumed fork base bytes"
    );
    assert_eq!(
        original,
        prefix(3, "REBUILT_FORK_QUESTION"),
        "rebuilt fork base bytes"
    );
    assert!(captures[2]["raw_body"]
        .as_str()
        .unwrap()
        .contains("SECOND_FORK_QUESTION"));
    assert!(!captures[1]["body"]["tools"].as_array().unwrap().is_empty());
    for other in &captures[2..] {
        assert_eq!(captures[1]["body"]["tools"], other["body"]["tools"]);
    }

    let stale = prepare().await.unwrap()["fork_id"].clone();
    let sent = open_tests::went_out(
        &runner,
        &owner,
        &json!({"send_id":"later", "prompt":"HEAD_ADVANCED"}),
    )
    .await;
    assert_eq!(
        ended(&runner, &owner, &sent["run_id"], 30).await["state"],
        "completed"
    );
    park().await;
    let refused = ask(&stale, "stale", "STALE_FORK_QUESTION")
        .await
        .unwrap_err();
    assert_eq!(refused.code, "fork_base_unavailable", "{refused:?}");
    assert!(!base(&stale).exists());
    assert_eq!(
        open_tests::captures(rig.mock.1).len() - before_head,
        5,
        "the stale ask reached no model"
    );

    assert!(base(&taken).is_file());
    open_tests::call_as(
        &runner,
        &owner,
        ops::SESSION_FORK_END,
        json!({"fork_id":taken}),
    )
    .await
    .unwrap();
    runner.fork_retention().await;
    assert!(
        !base(&taken).exists(),
        "ending the fork erases its private base"
    );
    assert!(
        base(&not_asked).is_file(),
        "another live fork keeps its base"
    );
    hosted.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs Pi in PI_BIN, Node and python3; loopback stand-in model"]
async fn real_pi_moves_between_folders_and_renders_the_same_next_request() {
    pi_move_and_return(false, false, false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs Pi in PI_BIN, Node and python3; loopback stand-in model"]
async fn real_pi_move_with_registered_name_preserves_next_request() {
    pi_move_and_return(false, true, false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs Pi in PI_BIN, Node and python3; loopback stand-in model"]
async fn real_pi_rebuilds_after_return_and_renders_the_same_next_request() {
    pi_move_and_return(true, false, false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs real Pi via PI_BIN; loopback stand-in model"]
async fn real_pi_follows_folder_then_moves_to_another_computer() {
    pi_move_and_return(false, false, true).await;
}

async fn pi_move_and_return(rebuild: bool, named: bool, follows_folder: bool) {
    use crate::agent_data::receive::FileHost;
    use crate::agent_streams::round_trip::{
        check_move_ride, check_running_move, for_agent_move, queue_move_ride, StreamMove, MOVE_RIDE,
    };

    let a = rig_with_capture("012345678".into(), None, true).await;
    let b = rig_with_capture("012345678".into(), None, true).await;
    let (a_hosted, from) = start_sessions(&a);
    let (b_hosted, to) = start_sessions(&b);
    let (mut from, to) = (for_agent_move(from), for_agent_move(to));
    let (source, receiver) = (open_tests::runner(&a.f), open_tests::runner(&b.f));
    let reference = from.session_ref().unwrap();
    let name = named.then(|| from.identity.session.clone());
    let name = name.as_deref();
    assert_eq!(to.session_ref().unwrap(), reference);
    let initial_folder = from.project_root().unwrap().to_owned();
    let distinct = b.data.join("longer-move-target-project");
    std::fs::create_dir(&distinct).unwrap();
    let mut to = to;
    to.set_folder(&distinct);
    let new_folder = to.project_root().unwrap();
    assert_ne!(initial_folder, new_folder);
    let with_ride = !rebuild && !named;
    let mut plan = open_tests::head_plan(false, false, false);
    if with_ride {
        plan["senders"] = json!([{"module":"magic-context"}]);
        open_tests::provider(&a.f)
            .tool_replies
            .lock()
            .unwrap()
            .insert(
                ("aft".into(), "bash".into()),
                json!({"content":[{"type":"text","text":"ok"}]}),
            );
    }
    let turn = |send, prompt| json!({"send_id":send,"prompt":prompt});
    let planned = |send, prompt| json!({"send_id":send,"prompt":prompt,"plan":plan,"model":{"provider":"probe","model":"probe"}});
    for mut params in [
        planned("t1", "Start the conversation."),
        turn("t2", "Keep this context."),
    ] {
        let hold = !rebuild && params["send_id"] == "t1";
        if hold {
            params["prompt"] = json!("HOLD_TURN Start the conversation.");
        } else if with_ride && params["send_id"] == "t2" {
            queue_move_ride(&source, &from, "move-ride", MOVE_RIDE).await;
            params["prompt"] = json!("TOOL_TURN Run the probe before the move.");
        }
        let sent = open_tests::went_out(&source, &from, &params).await;
        if hold {
            a.requested("HOLD_TURN Start the conversation.").await;
            check_running_move(
                &source,
                "pi-session",
                name.unwrap_or(&reference),
                &sent["run_id"],
            )
            .await;
            open_tests::release_held_reply(a.mock.1);
        }
        let end = ended(&source, &from, &sent["run_id"], 30).await;
        assert_eq!(end["state"], "completed", "{end}");
    }
    if with_ride {
        check_move_ride(&source, &from, "move-ride").await;
    }
    if follows_folder {
        let earlier = "A last question before the folder rename.";
        let sent = open_tests::went_out(&source, &from, &turn("before-rename", earlier)).await;
        assert_eq!(
            ended(&source, &from, &sent["run_id"], 30).await["state"],
            "completed"
        );
        let requested = |prompt: &str| {
            open_tests::captures(a.mock.1)
                .into_iter()
                .rev()
                .find_map(|capture| {
                    capture["raw_body"]
                        .as_str()
                        .filter(|body| body.contains(prompt))
                        .map(str::to_owned)
                })
                .unwrap()
        };
        let prior = requested(earlier);
        let before = source.session(&reference).unwrap().unwrap();
        let path = journal(&before);
        let original = std::fs::read(&path).unwrap();
        let renamed = initial_folder.with_file_name("renamed-project-at-source");
        std::fs::rename(&initial_folder, &renamed).unwrap();
        from.set_folder(&renamed);
        from.stamp.as_mut().unwrap().scope_epoch += 1;
        source.set_follows_folder(true);
        let prompt = "The project moved on this computer.";
        let sent = open_tests::went_out(&source, &from, &turn("renamed", prompt)).await;
        let end = ended(&source, &from, &sent["run_id"], 30).await;
        assert_eq!(end["state"], "completed", "{end}");
        let after = source.session(&reference).unwrap().unwrap();
        assert_eq!(before.lineage, after.lineage);
        assert_eq!(path, journal(&after));
        assert_eq!(
            thalamus_harness_pi::session_file::read_header(&path).unwrap()["cwd"],
            renamed.to_str().unwrap()
        );
        let written = std::fs::read(path).unwrap();
        let first = |bytes: &[u8]| bytes.iter().position(|byte| *byte == b'\n').unwrap() + 1;
        assert!(written[first(&written)..].starts_with(&original[first(&original)..]));
        crate::runner::assert_request_message_prefix(&prior, &requested(prompt));
    }
    let old_folder = from.project_root().unwrap();
    let before = source.session(&reference).unwrap().unwrap();
    assert!(crate::agent_streams::is_agent_head(&before));
    let target = crate::pi_hosted::sessions::plan_paths(&b.data, &reference)
        .unwrap()
        .session_file;
    let mut cut = StreamMove::export(&source, &reference, name, "pi-session", rebuild).await;
    let file = journal(&before);
    let original = std::fs::read(&file).unwrap();
    assert_eq!(
        thalamus_harness_pi::session_file::read_header(&file).unwrap()["cwd"],
        old_folder.to_str().unwrap()
    );
    let host = open_tests::host(&b.f).session_supervisor().unwrap();
    cut.receive(
        &receiver,
        &b.data,
        new_folder,
        FileHost::Pi(host),
        &target,
        true,
    )
    .await;
    cut.restart_receiver(&receiver).await;
    let received = std::fs::read_to_string(&target).unwrap();
    let (source_header, source_tail) = std::str::from_utf8(&original)
        .unwrap()
        .split_once('\n')
        .unwrap();
    let (receiver_header, receiver_tail) = received.split_once('\n').unwrap();
    let mut expected_header: Value = serde_json::from_str(source_header).unwrap();
    expected_header["cwd"] = json!(new_folder);
    assert_eq!(
        serde_json::from_str::<Value>(receiver_header).unwrap(),
        expected_header
    );
    assert_eq!(source_tail, receiver_tail);
    assert_ne!(source_header.len(), receiver_header.len());
    let metadata: String = receiver
        .move_store_for_test()
        .with_read(|conn| {
            conn.query_row(
                "SELECT metadata FROM runner_move_receive WHERE session_ref=?1",
                [&reference],
                |row| row.get(0),
            )
        })
        .unwrap();
    assert_eq!(
        serde_json::from_str::<Value>(&metadata).unwrap()["pi_header"],
        json!({"source_bytes":source_header.len()+1,"receiver_bytes":receiver_header.len()+1})
    );

    if rebuild {
        let sent = open_tests::went_out(
            &receiver,
            &to,
            &planned("away", "A turn on the other computer."),
        )
        .await;
        assert_eq!(
            ended(&receiver, &to, &sent["run_id"], 30).await["state"],
            "completed"
        );
        let appended = std::fs::read(&target).unwrap();
        assert_eq!(
            cut.file_tail(&receiver).await,
            appended.strip_prefix(received.as_bytes()).unwrap()
        );
    }
    cut.return_copy(
        &source,
        &from,
        &a.data,
        FileHost::Pi(open_tests::host(&a.f).session_supervisor().unwrap()),
        &file,
        rebuild.then_some((receiver.as_ref(), target.as_path())),
    )
    .await;
    let next = "What comes after the move?";
    let hidden_source = old_folder.with_extension("on-source-only");
    for (runner, binding, params) in [
        (
            &source,
            &from,
            if rebuild {
                planned("after-move", next)
            } else {
                turn("after-move", next)
            },
        ),
        (
            &receiver,
            &to,
            if rebuild {
                turn("after-move", next)
            } else {
                planned("after-move", next)
            },
        ),
    ] {
        let sent = open_tests::went_out(runner, binding, &params).await;
        let end = ended(runner, binding, &sent["run_id"], 30).await;
        assert_eq!(end["state"], "completed", "{end}");
        if std::ptr::eq(binding, &from) {
            std::fs::rename(old_folder, &hidden_source).unwrap();
        }
    }
    let after = receiver.session(&reference).unwrap().unwrap();
    assert_eq!(after.lineage, before.lineage);
    assert_eq!(after.project_root, new_folder.to_str().unwrap());
    assert_eq!(journal(&after), target);
    assert!(std::fs::metadata(&target).unwrap().len() > received.len() as u64);
    crate::agent_streams::round_trip::check_move_billing_root(
        &b.data.join("pi/roots.json"),
        "pi",
        &reference,
        received.len() as u64,
        named,
    );
    assert_eq!(
        after.host.unwrap().native_id,
        before.host.unwrap().native_id
    );
    let request = |port| {
        open_tests::captures(port)
            .into_iter()
            .rfind(|capture| {
                capture["raw_body"]
                    .as_str()
                    .is_some_and(|body| body.contains(next))
            })
            .and_then(|capture| capture["raw_body"].as_str().map(str::to_owned))
            .unwrap()
    };
    let actual = request(b.mock.1);
    if with_ride {
        assert_eq!(actual.matches(MOVE_RIDE).count(), 1, "{actual}");
    }
    assert!(
        !actual.contains(old_folder.to_str().unwrap()),
        "the source working folder reached the model"
    );
    assert_eq!(open_tests::listed_plan_calls(&b.f), 0);
    std::fs::rename(hidden_source, old_folder).unwrap();
    assert_eq!(actual, request(a.mock.1));
    b_hosted.shutdown().await;
    a_hosted.shutdown().await;
}

pub(super) fn start_sessions(rig: &Rig) -> (Hosted, crate::runner::Binding) {
    start_sessions_with_models(rig, probe_models(rig.mock.1))
}

pub(super) fn start_sessions_with_models(
    rig: &Rig,
    models: Value,
) -> (Hosted, crate::runner::Binding) {
    assert_eq!(
        run(args(&[
            "remove",
            "--data",
            rig.data.to_str().unwrap(),
            "--name",
            "demo"
        ])),
        0
    );
    let agent = crate::pi_hosted::sessions::prepare_agent(&rig.data, None).unwrap();
    std::fs::write(agent.join("models.json"), models.to_string()).unwrap();
    std::fs::write(
        agent.join("settings.json"),
        json!({"defaultProvider": "probe", "defaultModel": "probe",
            "compaction": {"enabled": false}, "cacheWarming": "off",
            "retry": {"enabled": false}})
        .to_string(),
    )
    .unwrap();
    let host = open_tests::host(&rig.f);
    let mut settings = rig.settings(host.clone());
    settings.update = crate::pi_hosted::supervise::drain::Settings::new(
        Arc::downgrade(&open_tests::runner(&rig.f)),
        Duration::from_secs(60),
    );
    let hosted = start_with(settings);
    assert!(host.starts_sessions());
    assert!(host.prefers_off_host_summarizers());

    let mut owner = crate::runner::stand_in::owner();
    owner.identity.harness = "pi".into();
    owner.identity.session = "send-started-pi".into();
    owner.set_folder(rig.data.parent().unwrap().join("work"));
    (hosted, owner)
}

pub(super) fn journal(session: &SessionRecord) -> PathBuf {
    session
        .launch
        .private_host_paths
        .as_ref()
        .unwrap()
        .session_dir
        .join("session.jsonl")
}

/// The computer of a chat is lost, and its store comes back on a computer whose user has
/// another home folder. The store is older than the chat's stream. The chat waits for its
/// folder, comes back whole in this computer's places, and goes on there.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs Pi in PI_BIN, Node and python3; loopback stand-in model"]
async fn real_pi_session_comes_back_on_another_computer() {
    comes_back_elsewhere(false).await;
}

/// The same for an agent's chat that had come to the lost computer by a move. What was counted
/// where it came from stays behind the same limit.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs Pi in PI_BIN, Node and python3; loopback stand-in model"]
async fn real_pi_moved_session_comes_back_on_another_computer() {
    comes_back_elsewhere(true).await;
}

async fn comes_back_elsewhere(moved: bool) {
    use crate::agent_data::receive::{FileHost, Receiver, TestInventory};
    use crate::agent_streams::round_trip::{
        back_up_store, backed_up, billed, comes_back_on_another_computer, whole_chat, FileHosts,
        Listed, NewComputer, Streaming,
    };
    use crate::agent_streams::round_trip::{for_agent_move, keep_for_billing, StreamMove};

    let old = rig_with_capture("012345678".into(), None, true).await;
    let (hosted, mut there) = start_sessions(&old);
    let runner = open_tests::runner(&old.f);
    let reference = there.session_ref().unwrap();
    let plan = open_tests::head_plan(false, false, false);
    let model = json!({"provider": "probe", "model": "probe"});
    // What follows in `file` on the part that was counted where the chat was before.
    let bytes_after_limit = |rig: &Rig, file: &Path| {
        let entry = billed(&rig.data.join("pi/roots.json"), &reference);
        let entry = entry.expect("the chat is on the billing list");
        let limit = entry["imported_through_bytes"].as_u64();
        limit.map(|limit| std::fs::read(file).unwrap().split_off(limit as usize))
    };
    let mut brought = None;
    if moved {
        there = for_agent_move(there);
        let origin = rig_with_capture("012345678".into(), None, true).await;
        let (from_hosted, from) = start_sessions(&origin);
        let from = for_agent_move(from);
        let source = open_tests::runner(&origin.f);
        let start = json!({"send_id": "t0", "prompt": "On the first computer.",
            "plan": plan, "model": model});
        let sent = open_tests::went_out(&source, &from, &start).await;
        let end = ended(&source, &from, &sent["run_id"], 30).await;
        assert_eq!(end["state"], "completed", "{end}");
        let cut = StreamMove::export(&source, &reference, None, "pi-session", true).await;
        let supervisor = open_tests::host(&old.f).session_supervisor().unwrap();
        let paths = crate::pi_hosted::sessions::plan_paths(&old.data, &reference).unwrap();
        cut.receive(
            &runner,
            &old.data,
            there.project_root().unwrap(),
            FileHost::Pi(supervisor),
            &paths.session_file,
            false,
        )
        .await;
        from_hosted.shutdown().await;
        brought = Some(cut);
    }
    let old_folder = there.project_root().unwrap().to_str().unwrap().to_owned();
    open_tests::provider(&old.f)
        .tool_replies
        .lock()
        .unwrap()
        .insert(
            ("aft".into(), "bash".into()),
            json!({"content":[{"type":"text","text":"ok"}]}),
        );
    let copy = tempfile::tempdir().unwrap();
    let kept = if moved { "pi-moved" } else { "pi" };
    for (send, prompt) in [
        ("t1", "Start the conversation."),
        ("t2", "TOOL_TURN Run the probe."),
        ("t3", "Keep this context."),
    ] {
        let mut params = json!({"send_id": send, "prompt": prompt});
        if send == "t1" {
            // A chat that a move brought starts here with a plan of its own too.
            params["plan"] = plan.clone();
            params["model"] = model.clone();
            if !moved {
                params["retention_policy"] = backed_up();
            }
        }
        let sent = open_tests::went_out(&runner, &there, &params).await;
        let end = ended(&runner, &there, &sent["run_id"], 30).await;
        assert_eq!(end["state"], "completed", "{end}");
        if send == "t1" {
            back_up_store(open_tests::store_folder(&old.f), copy.path());
            keep_for_billing(&format!("{kept}/1-at-the-backup"), &old.data);
        }
    }
    let said = whole_chat(&runner, &there).await;
    let session = runner.session(&reference).unwrap().unwrap();
    let old_file = journal(&session);
    hosted.shutdown().await;
    let versions = Arc::new(FileHosts("1.6.0".into()));
    let door = match brought {
        Some(cut) => cut.go_on(&runner, versions).await,
        None => {
            let mut streaming = Streaming::start(Listed::new(&runner, &[&reference]), versions);
            streaming.settle().await;
            streaming.stop();
            streaming.door.clone()
        }
    };
    let original = std::fs::read(&old_file).unwrap();
    let counted_here = bytes_after_limit(&old, &old_file);
    assert_eq!(counted_here.is_some(), moved);
    keep_for_billing(&format!("{kept}/2-when-it-was-lost"), &old.data);
    drop((session, runner, old));
    assert!(!old_file.exists());

    let mut new = rig_with_capture("012345678".into(), None, true).await;
    new.f = open_tests::fixture_on(copy);
    let (hosted, mut here) = start_sessions(&new);
    let runner = open_tests::runner(&new.f);
    if moved {
        here = for_agent_move(here);
        // The agent's project has no folder here either.
        let inventory = TestInventory {
            roots: Vec::new(),
            resolves: "the-project",
        };
        let supervisor = open_tests::host(&new.f).session_supervisor().unwrap();
        runner.set_move_receiver(
            Receiver::new(&new.data, door.clone(), Arc::new(inventory), None)
                .with_file_hosts(Some(FileHost::Pi(supervisor)), None),
        );
    }
    // A chat that is back is recovered by the watcher, which the module always runs.
    let watcher = runner.spawn_watcher();
    let before = open_tests::captures(new.mock.1).len();
    comes_back_on_another_computer(&runner, &here, &door, &NewComputer::default(), &old_folder)
        .await;
    let session = runner.session(&reference).unwrap().unwrap();
    let file = journal(&session);
    assert!(file.starts_with(&new.data), "{file:?}");
    let Some(crate::runner::store::harness_content::ContentLocator::Pi { file: named, .. }) =
        &session.content
    else {
        panic!("no Pi locator")
    };
    assert_eq!(*named, file);
    // Pi works in the folder that the first line names, so that one alone is changed.
    let written = std::fs::read(&file).unwrap();
    let after_first = |bytes: &[u8]| {
        let end = bytes.iter().position(|byte| *byte == b'\n').unwrap();
        bytes[end..].to_vec()
    };
    assert!(after_first(&written) == after_first(&original));
    let header = thalamus_harness_pi::session_file::read_header(&file).unwrap();
    assert_eq!(header["cwd"], session.project_root.as_str());
    assert_eq!(whole_chat(&runner, &here).await, said);
    assert_eq!(open_tests::captures(new.mock.1).len(), before);
    assert!(bytes_after_limit(&new, &file) == counted_here);

    let next = json!({"send_id": "t4", "prompt": "Fourth turn."});
    let sent = open_tests::went_out(&runner, &here, &next).await;
    let end = ended(&runner, &here, &sent["run_id"], 60).await;
    assert_eq!(end["state"], "completed", "{end}");
    let requests = open_tests::captures(new.mock.1);
    let request = requests.last().unwrap()["raw_body"].as_str().unwrap();
    for text in [
        "Start the conversation.",
        "TOOL_TURN Run the probe.",
        "Keep this context.",
        "Fourth turn.",
    ] {
        assert!(request.contains(text), "{text}: {request}");
    }
    watcher.abort();
    hosted.shutdown().await;
    keep_for_billing(&format!("{kept}/3-back-and-one-more-turn"), &new.data);
}

fn pi_identity(
    rig: &Rig,
    session: &SessionRecord,
) -> thalamus_harness::process_identity::ProcessIdentity {
    let paths = session.launch.private_host_paths.as_ref().unwrap();
    let path = thalamus_holder::record::record_path(
        &thalamus_holder::holders_dir(&rig.data),
        &paths.holder_id,
    );
    thalamus_holder::record::read_record(&path)
        .unwrap()
        .unwrap()
        .host
        .unwrap()
        .identity
}

async fn structured_rig() -> Rig {
    let script = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("src/pi_hosted/tests/real/structured_provider.py");
    rig_with_provider("012345678".into(), Some(&script)).await
}

fn structured(mode: &str) -> Value {
    json!({"mode":mode,"schema":{"type":"object","properties":{"answer":{"type":"string"}},"required":["answer"]}})
}

async fn structured_send(
    runner: &crate::runner::Runner,
    owner: &crate::runner::Binding,
    id: &str,
    prompt: &str,
    structured: Option<Value>,
    first: bool,
) -> Value {
    let mut send =
        json!({"send_id":id,"prompt":prompt,"model":{"provider":"probe","model":"probe"}});
    if first {
        send["plan"] = open_tests::head_plan(false, false, false);
        if structured
            .as_ref()
            .is_some_and(|request| request["mode"] == "final_text")
        {
            send["tools"] = json!([]);
        }
    }
    if let Some(structured) = structured {
        send["structured_output"] = structured;
    }
    open_tests::went_out(runner, owner, &send).await["run_id"].clone()
}

/// Pi creates its session file with the first reply, so a chat without one has no rows yet.
fn journal_rows(session: &SessionRecord) -> Vec<Value> {
    let text = match std::fs::read_to_string(journal(session)) {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => String::new(),
        text => text.unwrap(),
    };
    text.lines()
        .filter_map(|line| serde_json::from_str(line).ok())
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a real Pi install (PI_BIN), Node and python3"]
async fn real_pi_provider_step_pair() {
    let rig = structured_rig().await;
    let (_hosted, owner) = start_sessions(&rig);
    let runner = open_tests::runner(&rig.f);
    let provider = open_tests::provider(&rig.f);
    provider.tool_replies.lock().unwrap().insert(
        ("aft".into(), "bash".into()),
        json!({"content":[{"type":"text","text":"ok"}]}),
    );
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    *provider.tool_gate.lock().unwrap() = Some(gate.clone());
    let run = structured_send(&runner, &owner, "steps", "provider step pair", None, true).await;
    let mut calls = tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let calls: Vec<_> = provider
                .requests
                .lock()
                .unwrap()
                .iter()
                .filter(|(owner, body)| owner == "aft" && body["name"] == "bash")
                .map(|(_, body)| body.clone())
                .collect();
            if calls.len() == 2 {
                break calls;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("Pi starts both sibling calls before either returns");
    gate.add_permits(2);
    let status = ended(&runner, &owner, &run, 30).await;
    assert_eq!(status["state"], "completed", "{status}");
    calls.sort_by_key(|body| body["tool_call_id"].to_string());
    let mid = calls[0]["call_key"]
        .as_str()
        .unwrap()
        .split('/')
        .nth(1)
        .unwrap();
    let read = open_tests::call_as(&runner, &owner, "session.read", json!({"from_ordinal":1}))
        .await
        .unwrap();
    assert!(
        read["messages"]
            .as_array()
            .unwrap()
            .iter()
            .any(|entry| entry["mid"] == mid),
        "{read}"
    );
    assert_eq!(
        calls[0]["step"],
        json!({"message_id":mid,"index":0,"earlier":[],"done":[]})
    );
    assert_eq!(
        calls[1]["step"],
        json!({"message_id":mid,"index":1,"earlier":[0],"done":[]})
    );
    eprintln!("PI_PROVIDER_STEP_BODY {}", calls[1]);
}

async fn vector(
    runner: &crate::runner::Runner,
    owner: &crate::runner::Binding,
    run: &Value,
    status: &Value,
    name: &str,
) {
    let result = open_tests::call_as(runner, owner, "run.result", json!({"run_id":run}))
        .await
        .unwrap();
    assert_eq!(result["structured_output"], status["structured_output"]);
    assert_eq!(result["structured_output"]["enforcement"], "best_effort");
    assert_eq!(result["structured_output"]["reason"], "host_unsupported");
    if std::env::var_os("THALAMUS_PRINT_PI_STRUCTURED_VECTORS").is_some() {
        eprintln!(
            "PI_VECTOR {name} {}",
            json!({"run_status":status,"run_result":result})
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a real Pi install (PI_BIN), Node and python3"]
async fn real_pi_structured_submit_orders_siblings_and_ends_one_turn() {
    let rig = structured_rig().await;
    let (hosted, owner) = start_sessions(&rig);
    let baseline = open_tests::captures(rig.mock.1).len();
    let runner = open_tests::runner(&rig.f);
    let reference = owner.session_ref().unwrap();
    let provider = open_tests::provider(&rig.f);
    provider.tool_replies.lock().unwrap().insert(
        ("aft".into(), "bash".into()),
        json!({"content":[{"type":"text","text":"plan tool ran"}]}),
    );
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    *provider.tool_gate.lock().unwrap() = Some(gate.clone());
    let submit_gate = open_tests::hold_submit_acceptance(&rig.f);
    let run = structured_send(
        &runner,
        &owner,
        "ordered",
        "ordered siblings",
        Some(structured("submit_tool")),
        true,
    )
    .await;
    let session = runner.session(&reference).unwrap().unwrap();
    let native = &session.host.as_ref().unwrap().native_id.0;
    let mid = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let Some(row) = journal_rows(&session).into_iter().find(|row| {
                row["message"]["content"]
                    .as_array()
                    .is_some_and(|content| content.iter().any(|part| part["id"] == "submit"))
            }) {
                break row["id"].as_str().unwrap().to_owned();
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("Pi stored its reply");
    let exec = |value| {
        open_tests::on_demand_request(
            &rig.f,
            &reference,
            native,
            crate::bridge::shim_v4::PI_TOOLS_EXECUTE,
            value,
        )
    };
    assert!(
        open_tests::host(&rig.f)
            .runs_for_test(&reference)
            .iter()
            .all(|run| run.accepted_submits.is_empty()),
        "forced execute must precede acceptance"
    );
    let early = exec(json!({"call_id":"third","call_key":format!("{native}/{mid}/third"),"tool":"bash","args":{"command":"never run"}})).await.unwrap();
    assert_eq!(
        early,
        json!({"accepted":false,"reason":"skipped_after_submit"})
    );
    for call in [
        json!({"call_id":"first","tool":"bash","args":{"command":"not keyed"}}),
        json!({"call_id":"first","call_key":format!("{native}/no-row/first"),"tool":"bash","args":{"command":"unmatched"}}),
    ] {
        assert_eq!(exec(call).await.unwrap()["reason"], "unmatched_call_key");
    }
    let pending = open_tests::call_as(&runner, &owner, "run.status", json!({"run_id":run}))
        .await
        .unwrap();
    assert_eq!(pending["state"], "active", "{pending}");
    assert!(pending.get("structured_output").is_none(), "{pending}");
    let reopened = runner.surface_in_effect(&reference).await.unwrap();
    assert_eq!(
        reopened["tools"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|tool| tool["name"] == "submit_result")
            .count(),
        1
    );
    gate.add_permits(1);
    submit_gate.add_permits(1);
    let status = ended(&runner, &owner, &run, 30).await;
    assert_eq!(status["state"], "completed", "{status}");
    assert_eq!(
        status["structured_output"]["value"],
        json!({"answer":"accepted"}),
        "{status}"
    );
    assert_eq!(
        status["structured_output"]["skipped_siblings"]
            .as_array()
            .unwrap()
            .len(),
        2,
        "{status}"
    );
    assert!(status["structured_output"]["skipped_siblings"]
        .to_string()
        .contains("ill_typed"));
    assert_eq!(open_tests::captures(rig.mock.1).len() - baseline, 1);
    let rows = journal_rows(&session);
    let aborts: Vec<_> = rows
        .iter()
        .filter(|row| row["message"]["stopReason"] == "aborted")
        .collect();
    assert_eq!(aborts.len(), 1, "{rows:?}");
    assert_eq!(aborts[0]["message"]["content"], json!([]));
    assert!(rows
        .iter()
        .any(|row| row["message"]["toolCallId"] == "first"
            && row["message"]["content"]
                .to_string()
                .contains("plan tool ran")));
    assert!(rows
        .iter()
        .any(|row| row["message"]["toolCallId"] == "third"
            && row["message"]["content"]
                .to_string()
                .contains("skipped_after_submit")));
    let submitted = json!({"call_id":"submit","call_key":format!("{native}/{mid}/submit"),"tool":"submit_result","args":{"answer":"accepted"}});
    let replay = exec(submitted.clone()).await.unwrap();
    assert_eq!(replay["run_over"], true, "{replay}");
    assert_eq!(replay, exec(submitted).await.unwrap());
    assert_eq!(ended(&runner, &owner, &run, 1).await, status);
    vector(&runner, &owner, &run, &status, "submit-skipped").await;
    let display = open_tests::call_as(
        &runner,
        &owner,
        "session.history",
        json!({"form":"display","limit":100}),
    )
    .await
    .unwrap();
    assert!(
        !display["messages"]
            .as_array()
            .unwrap()
            .iter()
            .any(|entry| entry["mid"] == aborts[0]["id"]),
        "{display}"
    );

    let following = structured_send(
        &runner,
        &owner,
        "following",
        "next ordinary run",
        None,
        false,
    )
    .await;
    assert_eq!(
        ended(&runner, &owner, &following, 30).await["state"],
        "completed"
    );
    let captures = open_tests::captures(rig.mock.1).split_off(baseline);
    assert_eq!(captures.len(), 2, "{captures:?}");
    let names = |index: usize| {
        captures[index]["body"]["tools"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|tool| tool["function"]["name"] == "submit_result")
            .count()
    };
    assert_eq!(names(0), 1);
    assert_eq!(names(1), 0);
    *provider.tool_gate.lock().unwrap() = None;
    let ordinary =
        exec(json!({"call_id":"id-only","tool":"bash","args":{"command":"legacy path"}}))
            .await
            .unwrap();
    assert_eq!(ordinary["result"]["outcome"], "completed", "{ordinary}");
    hosted.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a real Pi install (PI_BIN), Node and python3"]
async fn real_pi_structured_final_text_is_validated() {
    let rig = structured_rig().await;
    let (hosted, owner) = start_sessions(&rig);
    let runner = open_tests::runner(&rig.f);
    let baseline = open_tests::captures(rig.mock.1).len();
    for (first, prompt, validation) in [
        (true, "final valid", "passed"),
        (false, "unparseable final text", "failed"),
    ] {
        let run = structured_send(
            &runner,
            &owner,
            validation,
            prompt,
            Some(structured("final_text")),
            first,
        )
        .await;
        let status = ended(&runner, &owner, &run, 30).await;
        assert_eq!(status["state"], "completed", "{status}");
        assert_eq!(
            status["structured_output"]["validation"], validation,
            "{status}"
        );
        if first {
            assert_eq!(
                status["structured_output"]["value"],
                json!({"answer":"final"})
            );
        }
        vector(
            &runner,
            &owner,
            &run,
            &status,
            &format!("final-text-{validation}"),
        )
        .await;
    }
    let calls = open_tests::captures(rig.mock.1).split_off(baseline);
    assert_eq!(calls.len(), 2);
    assert!(
        calls
            .iter()
            .all(|capture| capture["body"].get("tools").is_none()),
        "{calls:?}"
    );
    hosted.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a real Pi install (PI_BIN), Node and python3"]
async fn real_pi_structured_invalid_submit_does_not_end_the_turn() {
    let rig = structured_rig().await;
    let (hosted, owner) = start_sessions(&rig);
    let runner = open_tests::runner(&rig.f);
    let baseline = open_tests::captures(rig.mock.1).len();
    for (first, prompt, validation, request_count) in [
        (true, "invalid submit", "failed", 2),
        (false, "corrected submit", "passed", 2),
        (false, "no submit", "absent", 1),
    ] {
        let before = open_tests::captures(rig.mock.1).len();
        let run = structured_send(
            &runner,
            &owner,
            validation,
            prompt,
            Some(structured("submit_tool")),
            first,
        )
        .await;
        let status = ended(&runner, &owner, &run, 30).await;
        assert_eq!(status["state"], "completed", "{status}");
        assert_eq!(
            status["structured_output"]["validation"], validation,
            "{status}"
        );
        if validation == "failed" {
            assert!(status["structured_output"]["errors"]
                .to_string()
                .contains("#/answer"));
            assert!(status["structured_output"]["skipped_siblings"]
                .to_string()
                .contains("after_invalid"));
        }
        if validation == "passed" {
            assert_eq!(
                status["structured_output"]["value"],
                json!({"answer":"corrected"})
            );
        }
        assert_eq!(
            open_tests::captures(rig.mock.1).len() - before,
            request_count,
            "{status}"
        );
        vector(
            &runner,
            &owner,
            &run,
            &status,
            &format!("submit-{validation}"),
        )
        .await;
    }
    let calls = open_tests::captures(rig.mock.1).split_off(baseline);
    assert!(calls
        .iter()
        .all(|capture| capture["body"]["tools"]
            .as_array()
            .is_some_and(|tools| tools
                .iter()
                .filter(|tool| tool["function"]["name"] == "submit_result")
                .count()
                == 1)));

    // Pi checks format assertions, so its local validator doesn't take the `then`
    // branch for this answer. The runner treats `format` as an annotation and checks
    // both required properties. This exercises the runner's refusal, not Pi's own.
    let run = structured_send(
        &runner,
        &owner,
        "missing-confirmation",
        "check missing confirmation",
        Some(json!({"mode":"submit_tool","schema":{
            "type":"object",
            "if":{"properties":{"answer":{"format":"email"}}},
            "then":{"required":["confirmation", "é".repeat(300)]}
        }})),
        false,
    )
    .await;
    let status = ended(&runner, &owner, &run, 30).await;
    let output = &status["structured_output"];
    assert_eq!(output["validation"], "failed", "{status}");
    let session = runner
        .session(&owner.session_ref().unwrap())
        .unwrap()
        .unwrap();
    let result = journal_rows(&session)
        .into_iter()
        .find(|row| {
            row["message"]["role"] == "toolResult"
                && row["message"]["toolCallId"] == "missing_confirmation"
        })
        .expect("Pi recorded the rejected submit's tool result");
    assert_eq!(result["message"]["isError"], true, "{result}");
    let text = result["message"]["content"][0]["text"].as_str().unwrap();
    assert!(
        text.contains("invalid_submit: ")
            && text.contains("\"confirmation\" is a required property"),
        "{text}"
    );
    assert_eq!(output["errors_truncated"], true);
    let errors: Vec<_> = output["errors"]
        .as_array()
        .unwrap()
        .iter()
        .map(|error| error.as_str().unwrap())
        .collect();
    assert!(errors.iter().all(|error| error.len() <= 256));
    assert_eq!(
        text,
        format!("invalid_submit: {}\n[errors truncated]", errors.join("\n"))
    );
    hosted.shutdown().await;
}

#[cfg(target_os = "linux")]
fn report_attach_time(rig: &Rig, session: &SessionRecord) {
    let pi = pi_identity(rig, session);
    let (_, ticks) = pi.start.rsplit_once(':').unwrap();
    // Both measurements use time since boot: Pi's kernel start ticks and uptime at the
    // accepted tool-order report. This excludes model time and the holder's own startup.
    let clock = Command::new("getconf").arg("CLK_TCK").output().unwrap();
    assert!(clock.status.success());
    let hz = std::str::from_utf8(&clock.stdout)
        .unwrap()
        .trim()
        .parse::<f64>()
        .unwrap();
    let started = ticks.parse::<f64>().unwrap() / hz;
    let generation = &session.host.as_ref().unwrap().host.id.0;
    let generation = open_tests::host(&rig.f)
        .session_generation(generation)
        .unwrap();
    let ready = *generation.ready_boot_seconds.get().unwrap();
    assert!(ready >= started);
    eprintln!(
        "Pi process start to attach and tool-order report: {:.0} ms",
        (ready - started) * 1000.0
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a real Pi install (PI_BIN), Node and python3"]
async fn real_pi_send_started_call_joins_its_journal_dispatch() {
    use crate::runner::test_providers::{attach_to_runner, Mc};

    let rig = rig_with_commit("012345678".into()).await;
    let (hosted, owner) = start_sessions(&rig);
    let runner = open_tests::runner(&rig.f);
    let sqlite = open_tests::sqlite(&rig.f);
    attach_to_runner(&runner, &sqlite, &Arc::new(Mc::default()));
    let reference = owner.session_ref().unwrap();
    let provider = open_tests::provider(&rig.f);
    provider.tool_replies.lock().unwrap().insert(
        ("aft".into(), "bash".into()),
        json!({"content":[{"type":"text","text":"WORKER_PROVIDER_RESULT"}]}),
    );
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    *provider.tool_gate.lock().unwrap() = Some(gate.clone());
    let sent = open_tests::went_out(
        &runner,
        &owner,
        &json!({"send_id":"tool", "prompt":"TOOL_TURN for a send-started worker",
            "plan":open_tests::head_plan(false, false, false),
            "model":{"provider":"probe", "model":"probe"}}),
    )
    .await;
    let session = runner.session(&reference).unwrap().unwrap();
    let dispatched = tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            if let Some(body) =
                provider
                    .requests
                    .lock()
                    .unwrap()
                    .iter()
                    .find_map(|(module, body)| {
                        (module == "aft" && body["name"] == "bash").then(|| body.clone())
                    })
            {
                break body;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("the held call reached its provider");
    let header = thalamus_harness_pi::session_file::read_header(&journal(&session)).unwrap();
    let journal_id = header["id"].as_str().unwrap();
    assert_ne!(journal_id, owner.identity.session);
    let rows = journal_rows(&session);
    let (reply, call) = rows
        .iter()
        .find_map(|row| {
            row["message"]["content"]
                .as_array()?
                .iter()
                .find(|part| part["type"] == "toolCall")
                .map(|part| (row, part))
        })
        .unwrap();
    let mid = reply["id"].as_str().unwrap();
    let call_id = call["id"].as_str().unwrap();
    // The key that the provider gets, and every reader too.
    let key = format!("{journal_id}/{mid}/{call_id}");
    let store = crate::runner::store::Store::open(sqlite).unwrap();
    let (module, pin) = store
        .snapshot(&reference, |tx| Ok(tx.call_dispatch(&key)?.unwrap()))
        .unwrap();
    assert_eq!(module, "aft");
    assert_eq!(dispatched["schema_pin"], pin);
    assert_eq!(dispatched["call_key"], key);
    let run = &sent["run_id"];
    let list = || open_tests::call_as(&runner, &owner, "run.tool_calls", json!({"run_id":run}));
    assert_eq!(list().await.unwrap()["calls"][0]["call_key"], key);

    let mut history = runner
        .subscribe(&owner, &json!({"from":"start"}))
        .await
        .unwrap();
    let started = tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let frames = runner.poll(&mut history).unwrap();
            if let Some(started) = frames.into_iter().find(|frame| {
                frame["event"]["type"] == "tool_started" && frame["event"]["call_key"] == key
            }) {
                break started;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await;
    let mid_step = if started.is_ok() {
        let mut live = runner
            .subscribe(&owner, &json!({"from":"live"}))
            .await
            .unwrap();
        runner.poll(&mut live).unwrap().into_iter().find(|frame| {
            frame["event"]["type"] == "tool_started" && frame["event"]["call_key"] == key
        })
    } else {
        None
    };
    gate.add_permits(1);
    let end = ended(&runner, &owner, run, 30).await;
    assert_eq!(end["state"], "completed", "{end}");
    let started = started.expect("the held call's start was not durable before its answer");
    let mid_step = mid_step.expect("a live attach did not replay the held call's start");
    assert_eq!(mid_step["cursor"], started["cursor"]);
    assert_eq!(mid_step["event"], started["event"]);
    assert_eq!(started["event"]["schema_pin"], pin);
    let times = store
        .snapshot(&reference, |tx| tx.call_times(&key))
        .unwrap();
    assert_eq!(started["event"]["started_at"].as_u64(), times.dispatched_at);
    assert!(times.dispatched_at.is_some());
    assert_eq!(started["event"]["arguments"], call["arguments"].to_string());
    let mut attach = runner
        .subscribe(&owner, &json!({"from":"start"}))
        .await
        .unwrap();
    let frames = runner.poll(&mut attach).unwrap();
    let finished = frames
        .iter()
        .map(|frame| &frame["event"])
        .find(|event| event["type"] == "tool_finished" && event["call_key"] == key)
        .unwrap();
    assert!(times.answered_at.is_some());
    assert_eq!(finished["finished_at"].as_u64(), times.answered_at);
    assert_eq!(finished["schema_pin"], pin);
    let listed = list().await.unwrap();
    assert_eq!(listed["calls"][0]["call_key"], key);
    assert_eq!(listed["calls"][0]["dispatched_to"], module);
    let display = open_tests::call_as(
        &runner,
        &owner,
        "session.history",
        json!({"form":"display"}),
    )
    .await
    .unwrap();
    let row = display["messages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["mid"] == mid)
        .unwrap();
    let shown = row["row"]["parts"]
        .as_array()
        .unwrap()
        .iter()
        .find(|part| part["call_key"] == key)
        .unwrap();
    assert_eq!(shown["schema_pin"], pin);
    // A reader may still have the name that versions up to 0.1.4 gave the call.
    let older = format!("{}/{mid}/{call_id}", owner.identity.session);
    for (named, code) in [
        (key, "unknown_tag"),
        (older, "unknown_tag"),
        (format!("another/{mid}/{call_id}"), "unknown_call"),
    ] {
        let params = json!({"tag":0, "call_key":named});
        let refusal = open_tests::call_as(&runner, &owner, "session.read", params)
            .await
            .unwrap_err();
        assert_eq!(refusal.code, code, "{named}: {refusal:?}");
    }
    hosted.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a real Pi install (PI_BIN), Node and python3"]
async fn real_pi_runs_a_tool_with_a_dot_in_its_name() {
    let rig = rig_with_commit("012345678".into()).await;
    let (hosted, owner) = start_sessions(&rig);
    let runner = open_tests::runner(&rig.f);
    let provider = open_tests::provider(&rig.f);
    let mut plan = open_tests::head_plan(false, false, false);
    provider.probe_tools(
        &mut plan,
        "aft",
        &["probe.search_code", "probe_search_code"],
    );
    provider.tool_replies.lock().unwrap().insert(
        ("aft".into(), "probe.search_code".into()),
        json!({"content":[{"type":"text","text":"THE_DOTTED_TOOL_RAN"}]}),
    );
    let sent = open_tests::went_out(
        &runner,
        &owner,
        &json!({
            "send_id":"dotted", "prompt":"DOTTED_TOOL_PROBE", "plan":plan,
            "model":{"provider":"probe", "model":"probe"}
        }),
    )
    .await;
    let run = &sent["run_id"];
    let status = ended(&runner, &owner, run, 30).await;
    assert_eq!(status["state"], "completed", "{status}");
    let captures = open_tests::captures(rig.mock.1);
    let request = &captures
        .iter()
        .find(|r| {
            r["body"]["messages"]
                .to_string()
                .contains("DOTTED_TOOL_PROBE")
        })
        .unwrap()["body"];
    let tools = request["tools"].as_array().unwrap();
    for name in ["probe_search_code_HuyCFG", "probe_search_code"] {
        assert!(
            tools.iter().any(|tool| tool["function"]["name"] == name),
            "{tools:?}"
        );
    }
    assert!(captures.iter().any(|request| request["body"]["messages"]
        .to_string()
        .contains("THE_DOTTED_TOOL_RAN")));
    let calls = open_tests::call_as(&runner, &owner, "run.tool_calls", json!({"run_id": run}))
        .await
        .unwrap();
    assert_eq!(calls["calls"][0]["name"], "probe.search_code", "{calls}");
    hosted.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a real Pi install (PI_BIN), Node and python3"]
async fn real_pi_session_starts_from_a_worker_plan() {
    let rig = rig_with_commit("012345678".into()).await;
    let (hosted, owner) = start_sessions(&rig);
    let runner = open_tests::runner(&rig.f);
    let reference = owner.session_ref().unwrap();
    assert!(runner.session(&reference).unwrap().is_none());
    let provider = open_tests::provider(&rig.f);
    provider.tool_replies.lock().unwrap().insert(
        ("aft".into(), "bash".into()),
        json!({"content":[{"type":"text","text":"WORKER_PROVIDER_RESULT"}]}),
    );
    let plan = open_tests::head_plan(false, false, false);
    let marker = "TOOL_TURN for a send-started worker";
    let sent = open_tests::went_out(
        &runner,
        &owner,
        &json!({
            "send_id": "start", "prompt": marker, "plan": plan,
            "model": {"provider": "probe", "model": "probe-think", "variant": "none"}
        }),
    )
    .await;
    let session = runner.session(&reference).unwrap().unwrap();
    #[cfg(target_os = "linux")]
    report_attach_time(&rig, &session);
    let end = ended(&runner, &owner, &sent["run_id"], 30).await;
    assert_eq!(end["state"], "completed", "{end}");
    let display = open_tests::call_as(
        &runner,
        &owner,
        "session.history",
        json!({"form":"display"}),
    )
    .await
    .unwrap();
    let own_reply = journal_rows(&session)
        .into_iter()
        .rfind(|row| {
            row["message"]["role"] == "assistant" && row["message"]["stopReason"] == "stop"
        })
        .unwrap();
    assert_eq!(own_reply["message"]["model"], "probe-think");
    let displayed = display["messages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["mid"] == own_reply["id"])
        .unwrap();
    assert_eq!(
        displayed["row"]["model"], own_reply["message"]["model"],
        "{displayed}"
    );
    let state = open_tests::host(&rig.f)
        .rpc_of(&session.key)
        .unwrap()
        .get_state()
        .await
        .unwrap();
    assert_eq!(state["autoCompactionEnabled"], false, "{state}");
    // Pi's word for the effort `none`.
    assert_eq!(state["thinkingLevel"], "off", "{state}");
    let body: Vec<Value> = open_tests::captures(rig.mock.1)
        .into_iter()
        .map(|capture| capture["body"].clone())
        .filter(|body| body["messages"].to_string().contains(marker))
        .collect();
    assert_eq!(body.len(), 2, "the tool call and its follow-up: {body:?}");
    let system = &body[0]["messages"][0];
    assert!(
        matches!(system["role"].as_str(), Some("system" | "developer")),
        "{system}"
    );
    assert!(
        system["content"].to_string().contains("Frozen Pi system"),
        "{system}"
    );
    let mut actual: Vec<_> = body[0]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .map(|tool| tool["function"]["name"].as_str().unwrap())
        .collect();
    let mut expected: Vec<_> = plan["composition"]["providers"]
        .as_array()
        .unwrap()
        .iter()
        .flat_map(|provider| provider["tools"].as_array().unwrap())
        .map(|tool| tool["name"].as_str().unwrap())
        .collect();
    actual.sort_unstable();
    expected.sort_unstable();
    assert_eq!(actual, expected, "only the worker plan's tools are offered");
    assert!(body[1]["messages"]
        .to_string()
        .contains("WORKER_PROVIDER_RESULT"));
    assert_eq!(open_tests::listed_plan_calls(&rig.f), 0);
    let native = &session.host.as_ref().unwrap().native_id;
    let path = journal(&session);
    assert!(path.starts_with(rig.data.join("pi-sessions")), "{path:?}");
    let header = thalamus_harness_pi::session_file::read_header(&path).unwrap();
    assert_eq!(header["id"], native.0);
    assert_eq!(session.launch.native_id.as_ref(), Some(native));
    assert!(std::fs::read_to_string(&path).unwrap().contains(marker));
    hosted.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a real Pi install (PI_BIN), Node and python3"]
async fn real_pi_session_tool_free_turns_survive_idle_stop() {
    let rig = rig_with_commit("012345678".into()).await;
    let (hosted, owner) = start_sessions(&rig);
    let runner = open_tests::runner(&rig.f);
    let reference = owner.session_ref().unwrap();
    let first = "PI_TOOL_FREE_BEFORE_IDLE";
    let second = "PI_TOOL_FREE_AFTER_IDLE";
    let sent = open_tests::went_out(
        &runner,
        &owner,
        &json!({
            "send_id":"before", "prompt":first, "tools":[],
            "model":{"provider":"probe", "model":"probe"}
        }),
    )
    .await;
    let end = ended(&runner, &owner, &sent["run_id"], 30).await;
    assert_eq!(end["state"], "completed", "{end}");
    let session = runner.session(&reference).unwrap().unwrap();
    let first_pi = pi_identity(&rig, &session);
    let path = journal(&session);
    let host = open_tests::host(&rig.f);
    let supervisor = host.session_supervisor().unwrap();
    let deadline = Instant::now() + Duration::from_secs(30);
    // Use the same idle pass as production with an elapsed idle threshold, without
    // waiting for the wall clock or changing the installed settings.
    loop {
        supervisor.park_idle(Duration::ZERO).await;
        if runner.session(&reference).unwrap().unwrap().parked {
            break;
        }
        assert!(Instant::now() < deadline, "Pi did not become parkable");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_ne!(
        read_identity(first_pi.pid).unwrap().as_ref(),
        Some(&first_pi)
    );
    assert!(path.is_file());

    let sent = open_tests::went_out(
        &runner,
        &owner,
        &json!({"send_id": "after", "prompt": second}),
    )
    .await;
    let end = ended(&runner, &owner, &sent["run_id"], 30).await;
    assert_eq!(end["state"], "completed", "{end}");
    let resumed = runner.session(&reference).unwrap().unwrap();
    assert_ne!(pi_identity(&rig, &resumed), first_pi);
    assert_eq!(journal(&resumed), path);
    assert_eq!(resumed.launch.native_id, session.launch.native_id);

    let bodies: Vec<_> = open_tests::captures(rig.mock.1)
        .into_iter()
        .map(|capture| capture["body"].clone())
        .filter(|body| body["messages"].to_string().contains(first))
        .collect();
    assert_eq!(
        bodies.len(),
        2,
        "both sends see the first user message: {bodies:?}"
    );
    assert!(bodies[1]["messages"].to_string().contains(second));
    assert!(bodies[1]["messages"].to_string().contains("PROBE_DONE"));
    for body in bodies {
        assert!(
            body.get("tools").is_none(),
            "tool-free request sent tools: {body}"
        );
    }
    hosted.shutdown().await;
}

/// A chat started with `tools: []` offers the model no tool on any request: not its plan's,
/// not Pi's own, not one a later plan adds, and none after its Pi and the module started
/// again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a real Pi install (PI_BIN), Node and python3"]
async fn real_pi_no_tools_chat_offers_none_after_a_plan_refresh_and_a_restart() {
    let mut rig = rig_with_commit("012345678".into()).await;
    let (hosted, owner) = start_sessions(&rig);
    let runner = open_tests::runner(&rig.f);
    let describe = open_tests::call_as(&runner, &owner, "role.describe", json!({}))
        .await
        .unwrap();
    assert!(
        cortexkit_role_llm_runner::describe::check_describe(&describe)
            .unwrap()
            .declares("no_tools"),
        "{describe}"
    );
    let plan = open_tests::head_plan(false, false, false);
    let turn = async |runner: &crate::runner::Runner, params: Value| {
        let sent = open_tests::went_out(runner, &owner, &params).await;
        let end = ended(runner, &owner, &sent["run_id"], 60).await;
        assert_eq!(end["state"], "completed", "{end}");
    };
    turn(
        &runner,
        json!({"send_id":"first", "prompt":"NO_TOOLS_FIRST", "tools":[], "plan":plan,
            "model":{"provider":"probe", "model":"probe"}}),
    )
    .await;

    let mut wider = plan;
    open_tests::provider(&rig.f).no_argument_probes(&mut wider, "aft");
    let accepted = open_tests::call_as(
        &runner,
        &owner,
        "session.refresh",
        json!({"plan":wider, "policy":"immediately", "generation":1}),
    )
    .await
    .unwrap();
    assert_eq!(accepted["accepted_generation"], 1, "{accepted}");
    turn(
        &runner,
        json!({"send_id":"second", "prompt":"NO_TOOLS_SECOND"}),
    )
    .await;
    let applied = open_tests::call_as(&runner, &owner, "session.baseline", json!({}))
        .await
        .unwrap();
    assert_eq!(applied["baseline"]["applied_generation"], 1, "{applied}");
    let widened = open_tests::call_as(
        &runner,
        &owner,
        "session.send",
        json!({"send_id":"widen", "prompt":"never sent", "tools":[]}),
    )
    .await
    .unwrap_err();
    assert_eq!(widened.code, "invalid_params", "{widened:?}");
    assert_eq!(widened.detail, Some(json!({"field":"tools"})));
    drop(runner);

    rig.go_away(hosted).await;
    rig.generation
        .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    let hosted = super::on_demand_restart::boot(&rig);
    let runner = open_tests::runner(&rig.f);
    turn(
        &runner,
        json!({"send_id":"third", "prompt":"NO_TOOLS_THIRD"}),
    )
    .await;

    let bodies: Vec<_> = open_tests::captures(rig.mock.1)
        .into_iter()
        .map(|capture| capture["body"].clone())
        .filter(|body| body["messages"].to_string().contains("NO_TOOLS_FIRST"))
        .collect();
    assert_eq!(bodies.len(), 3, "{bodies:?}");
    for (body, prompt) in bodies
        .iter()
        .zip(["NO_TOOLS_FIRST", "NO_TOOLS_SECOND", "NO_TOOLS_THIRD"])
    {
        assert!(body["messages"].to_string().contains(prompt), "{body}");
        for member in ["tools", "functions", "tool_choice"] {
            assert!(body.get(member).is_none(), "{prompt} sent {member}: {body}");
        }
    }
    hosted.shutdown().await;
}
