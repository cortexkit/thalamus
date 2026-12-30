use super::*;
use std::sync::Arc;

pub(super) fn boot(rig: &Rig) -> Hosted {
    let runner = open_tests::runner(&rig.f);
    let host = open_tests::host(&rig.f);
    runner.set_carry_containment(true);
    runner.seed_pi_session_files(host.as_ref()).unwrap();
    crate::pi_hosted::recovering(&rig.data, &host);
    tokio::spawn(runner.background_recovery());
    let mut settings = rig.settings(host);
    settings.update = crate::pi_hosted::supervise::drain::Settings::new(
        Arc::downgrade(&runner),
        Duration::from_secs(60),
    );
    start_with(settings)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a real Pi install (PI_BIN), Node and python3"]
async fn real_pi_plan_pause_resumes_the_request_after_a_tool() {
    let rig = rig().await;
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
    std::fs::write(
        agent.join("models.json"),
        probe_models(rig.mock.1).to_string(),
    )
    .unwrap();
    std::fs::write(
        agent.join("settings.json"),
        json!({
            "defaultProvider":"probe", "defaultModel":"probe", "compaction":{"enabled":false},
            "cacheWarming":"off", "retry":{"enabled":false}
        })
        .to_string(),
    )
    .unwrap();
    let mut owner = crate::runner::stand_in::owner();
    owner.identity.harness = "pi".into();
    owner.identity.session = "on-demand-plan-pause".into();
    owner.set_folder(rig.data.parent().unwrap().join("work"));
    owner.stamp.as_mut().unwrap().kind = subc_protocol::scope::ScopeKind::Head;
    let hosted = boot(&rig);
    let runner = open_tests::runner(&rig.f);
    runner.set_plan_pauses(true);
    let provider = open_tests::provider(&rig.f);
    let mut plan = open_tests::head_plan(false, false, false);
    provider.no_argument_probes(&mut plan, "aft");
    let turn = open_tests::went_out(&runner, &owner, &json!({"send_id":"plan-wait", "prompt":"NO_PROPERTIES_PROBE PI_PLAN_PAUSE SAYS:The same answer continued on Pi.",
        "plan":plan, "model":{"provider":"probe", "model":"probe"}})).await;
    let run = &turn["run_id"];
    let paused = tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let status = open_tests::call_as(&runner, &owner, "run.status", json!({"run_id": run}))
                .await
                .unwrap();
            if status["state"] != "active" {
                break status;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("Pi did not report the refusal");
    assert_eq!(paused["state"], "paused", "{paused}");
    assert_eq!(paused["reason"], "account_limit");
    let requests = || {
        open_tests::captures(rig.mock.1)
            .into_iter()
            .map(|mut capture| capture["body"]["messages"].take())
            .filter(|messages| {
                messages.to_string().contains("PI_PLAN_PAUSE")
                    && messages.as_array().is_some_and(|messages| {
                        messages
                            .last()
                            .is_some_and(|message| message["role"] == "tool")
                    })
            })
            .collect::<Vec<_>>()
    };
    let before = requests();
    assert_eq!(before.len(), 1, "{before:?}");
    runner.advance_clock_for_test(301_000);
    runner.sweep().await;
    let done = ended(&runner, &owner, run, 60).await;
    assert_eq!(done["state"], "completed", "{done}");
    assert_eq!(requests(), [before[0].clone(), before[0].clone()]);
    let page = runner
        .dispatch(&owner, br#"{"method":"session.read","params":{}}"#)
        .await
        .unwrap();
    assert!(!page.contains("PROBE_PI_PLAN_LIMIT"), "{page}");
    assert_eq!(
        page.matches("The same answer continued on Pi.").count(),
        2,
        "the user prompt and one answer: {page}"
    );
    hosted.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a real Pi install (PI_BIN), Node and python3; also runs on the macOS restart-survival builder"]
async fn real_pi_session_turn_survives_module_restart() {
    let mut rig = rig().await;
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
    std::fs::write(
        agent.join("models.json"),
        probe_models(rig.mock.1).to_string(),
    )
    .unwrap();
    // Start on the mock provider before the extension reports its model in open.
    std::fs::write(agent.join("settings.json"), json!({
        "defaultProvider":"probe", "defaultModel":"probe", "compaction":{"enabled":false}, "cacheWarming":"off"
    }).to_string()).unwrap();
    let mut owner = crate::runner::stand_in::owner();
    owner.identity.harness = "pi".into();
    owner.identity.session = "on-demand-restart-worker".into();
    owner.set_folder(rig.data.parent().unwrap().join("work"));
    let reference = owner.session_ref().unwrap();
    let hosted = boot(&rig);
    let runner = open_tests::runner(&rig.f);
    let marker = "HOLD_TURN on-demand across a restart";
    let turn = open_tests::went_out(
        &runner,
        &owner,
        &json!({"send_id":"across", "prompt":marker,
        "tools":[], "model":{"provider":"probe", "model":"probe"}}),
    )
    .await;
    rig.requested(marker).await;
    let session = runner.session(&reference).unwrap().unwrap();
    let generation = session.host.as_ref().unwrap().host.id.0.clone();
    let path = thalamus_holder::record::record_path(
        &thalamus_holder::holders_dir(&rig.data),
        &session
            .launch
            .private_host_paths
            .as_ref()
            .unwrap()
            .holder_id,
    );
    let holder = thalamus_holder::record::read_record(&path)
        .unwrap()
        .unwrap();
    assert_eq!(holder.pi.as_ref().unwrap().head, session.key);
    assert_eq!(holder.pi.as_ref().unwrap().launch_token_hash, generation);
    let pi = holder.host.as_ref().unwrap().identity.clone();
    let epoch = open_tests::epoch(&rig.f);
    drop(runner);

    rig.go_away(hosted).await;
    assert!(open_tests::epoch(&rig.f) > epoch);
    rig.generation
        .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    let hosted = boot(&rig);
    let runner = open_tests::runner(&rig.f);
    let host = open_tests::host(&rig.f);
    until(
        "the original on-demand Pi to reopen",
        60,
        &rig.stderr,
        || {
            host.session_generation(&generation)
                .is_some_and(|generation| generation.is_active())
        },
    )
    .await;
    assert_eq!(open_tests::listed_plan_calls(&rig.f), 0);
    assert_eq!(read_identity(pi.pid).unwrap(), Some(pi));
    assert_eq!(
        thalamus_holder::record::read_record(&path)
            .unwrap()
            .unwrap()
            .holder,
        holder.holder
    );
    assert_eq!(
        runner.session(&reference).unwrap().unwrap().incarnation,
        session.incarnation
    );
    open_tests::release_held_reply(rig.mock.1);
    let end = ended(&runner, &owner, &turn["run_id"], 60).await;
    assert_eq!(end["state"], "completed", "{end}");
    assert_eq!(
        open_tests::captures(rig.mock.1)
            .iter()
            .filter(|capture| capture["body"].to_string().contains(marker))
            .count(),
        1
    );
    hosted.shutdown().await;
}

/// [`real_pi_session_turn_survives_module_restart`] after a turn that called a plan tool
/// (`probe_no_properties` on `aft`): the instance that ran the call is let go at once, so
/// the next instance opens the store again (`open_tests::reopened` waits for the old
/// instance's last store handle), and the session takes another turn under it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a real Pi install (PI_BIN), Node and python3"]
async fn real_pi_session_tool_turn_survives_module_restart() {
    let mut rig = rig().await;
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
    std::fs::write(
        agent.join("models.json"),
        probe_models(rig.mock.1).to_string(),
    )
    .unwrap();
    std::fs::write(agent.join("settings.json"), json!({
        "defaultProvider":"probe", "defaultModel":"probe", "compaction":{"enabled":false}, "cacheWarming":"off"
    }).to_string()).unwrap();
    let mut owner = crate::runner::stand_in::owner();
    owner.identity.harness = "pi".into();
    owner.identity.session = "on-demand-tool-restart-worker".into();
    owner.set_folder(rig.data.parent().unwrap().join("work"));
    let hosted = boot(&rig);
    let runner = open_tests::runner(&rig.f);
    let provider = open_tests::provider(&rig.f);
    let mut plan = open_tests::head_plan(false, false, false);
    provider.no_argument_probes(&mut plan, "aft");
    let turn = open_tests::went_out(
        &runner,
        &owner,
        &json!({"send_id": "tool", "prompt": "NO_PROPERTIES_PROBE before a restart",
            "plan": plan, "model": {"provider": "probe", "model": "probe"}}),
    )
    .await;
    let end = ended(&runner, &owner, &turn["run_id"], 60).await;
    assert_eq!(end["state"], "completed", "{end}");
    assert!(
        provider
            .requests
            .lock()
            .unwrap()
            .iter()
            .any(|(module, body)| module == "aft" && body["name"] == "probe_no_properties"),
        "the turn called no plan tool"
    );
    let epoch = open_tests::epoch(&rig.f);
    drop((runner, provider));

    rig.go_away(hosted).await;
    assert!(open_tests::epoch(&rig.f) > epoch);
    rig.generation
        .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    let hosted = boot(&rig);
    let runner = open_tests::runner(&rig.f);
    let turn = open_tests::went_out(
        &runner,
        &owner,
        &json!({"send_id": "after", "prompt": "Reply with done."}),
    )
    .await;
    let end = ended(&runner, &owner, &turn["run_id"], 60).await;
    assert_eq!(end["state"], "completed", "{end}");
    hosted.shutdown().await;
}

/// A restart of the module while a plan tool runs leaves the Pi and its turn alone.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a real Pi install (PI_BIN), Node and python3"]
async fn real_pi_session_survives_a_module_restart_during_a_tool_call() {
    let mut rig = rig().await;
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
    std::fs::write(
        agent.join("models.json"),
        probe_models(rig.mock.1).to_string(),
    )
    .unwrap();
    std::fs::write(agent.join("settings.json"), json!({
        "defaultProvider":"probe", "defaultModel":"probe", "compaction":{"enabled":false}, "cacheWarming":"off"
    }).to_string()).unwrap();
    let mut owner = crate::runner::stand_in::owner();
    owner.identity.harness = "pi".into();
    owner.identity.session = "on-demand-held-tool-worker".into();
    owner.set_folder(rig.data.parent().unwrap().join("work"));
    let reference = owner.session_ref().unwrap();
    let hosted = boot(&rig);
    let runner = open_tests::runner(&rig.f);
    let provider = open_tests::provider(&rig.f);
    let mut plan = open_tests::head_plan(false, false, false);
    provider.no_argument_probes(&mut plan, "aft");
    ends_with_the_restart(&provider, "probe_no_properties");
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    *provider.tool_gate.lock().unwrap() = Some(gate.clone());
    let turn = open_tests::went_out(
        &runner,
        &owner,
        &json!({"send_id": "tool", "prompt": "NO_PROPERTIES_PROBE over a restart",
            "plan": plan, "model": {"provider": "probe", "model": "probe"}}),
    )
    .await;
    let sent = || {
        let requests = provider.requests.lock().unwrap();
        let mut calls = requests.iter().filter(|(module, _)| module == "aft");
        let call = calls.find(|(_, body)| body["name"] == "probe_no_properties")?;
        Some(call.1["call_key"].as_str().unwrap().to_owned())
    };
    until("the plan tool to run", 60, &rig.stderr, || sent().is_some()).await;
    let key = sent().unwrap();
    open_tests::made_by_host_start(&rig.f, &runner, &reference);
    let session = runner.session(&reference).unwrap().unwrap();
    let generation = session.host.as_ref().unwrap().host.id.0.clone();
    let path = thalamus_holder::record::record_path(
        &thalamus_holder::holders_dir(&rig.data),
        &session
            .launch
            .private_host_paths
            .as_ref()
            .unwrap()
            .holder_id,
    );
    let holder = thalamus_holder::record::read_record(&path)
        .unwrap()
        .unwrap();
    let pi = holder.host.as_ref().unwrap().identity.clone();
    let call = runner.tool_call_record(&reference, &key).unwrap().unwrap();
    let scope = serde_json::from_str(&call.scope).unwrap();
    runner.set_restarting_with_hosts(true);
    gate.add_permits(1);
    until("the call to lose its route", 30, &rig.stderr, || {
        let errors = provider.tool_errors.lock().unwrap();
        errors.values().all(|left| left.is_empty())
    })
    .await;
    drop((runner, provider));

    rig.go_away(hosted).await;
    let provider = open_tests::provider(&rig.f);
    provider.late_results.lock().unwrap().insert("aft".into());
    provider
        .withdraw_replies
        .lock()
        .unwrap()
        .insert("aft".into(), [Ok(json!({"answer":"unknown_call"}))].into());
    rig.generation
        .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    let hosted = boot(&rig);
    let runner = open_tests::runner(&rig.f);
    let host = open_tests::host(&rig.f);
    until(
        "the original on-demand Pi to reopen",
        60,
        &rig.stderr,
        || {
            host.session_generation(&generation)
                .is_some_and(|generation| generation.is_active())
        },
    )
    .await;
    tokio::time::sleep(Duration::from_secs(8)).await;
    assert_eq!(read_identity(pi.pid).unwrap(), Some(pi));
    answers_late(&provider, scope, &key, "ANSWERED_AFTER_THE_RESTART");
    let end = ended(&runner, &owner, &turn["run_id"], 90).await;
    assert_eq!(end["state"], "completed", "{end}");
    hosted.shutdown().await;
}

/// A long result is cut once: the text the host saved and the text in each later model
/// request are the same, also after a restart.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a real Pi install (PI_BIN), Node and python3"]
async fn real_pi_saves_the_cut_result_it_sends_and_keeps_it_after_a_restart() {
    use crate::runner::test_fakes::{long_answers, model_tool_results};
    let mut rig = rig_with_commit("012345678".into()).await;
    let (mut hosted, owner) = super::on_demand::start_sessions(&rig);
    let mut before = Vec::new();
    for stage in ["first", "restart"] {
        if stage == "restart" {
            rig.go_away(hosted).await;
            rig.generation
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            hosted = boot(&rig);
        }
        let runner = open_tests::runner(&rig.f);
        for (i, answer) in long_answers().into_iter().enumerate() {
            let name = answer.name;
            let mut owner = owner.clone();
            owner.identity.session = format!("saved-cut-{name}");
            let mut send = json!({"prompt":"Reply with done.","send_id":stage,
                "model":{"provider":"probe","model":"probe"}});
            if stage == "first" {
                let provider = open_tests::provider(&rig.f);
                let mut plan = open_tests::head_plan(false, false, false);
                provider.no_argument_probes(&mut plan, "aft");
                answer.script(&provider, ("aft".into(), "probe_no_properties".into()));
                send["prompt"] = json!(format!("NO_PROPERTIES_PROBE {name}"));
                send["plan"] = plan;
            }
            let turn = open_tests::went_out(&runner, &owner, &send).await;
            let end = ended(&runner, &owner, &turn["run_id"], 60).await;
            assert_eq!(end["state"], "completed", "{name} {stage}: {end}");
            let request = open_tests::captures(rig.mock.1)
                .into_iter()
                .rfind(|request| !model_tool_results(request, false).is_empty())
                .expect("a model request with the result");
            let results = model_tool_results(&request, false);
            let [result] = results.as_slice() else {
                panic!("{name} {stage}: expected one tool result");
            };
            let saved = open_tests::call_as(
                &runner,
                &owner,
                "session.history",
                json!({"form":"display"}),
            )
            .await
            .unwrap();
            answer.check(&saved, result);
            if stage == "first" {
                before.push(result.clone());
            } else {
                assert_eq!(*result, before[i], "{name}: the restart changed the result");
            }
        }
    }
    hosted.shutdown().await;
}

fn copy_tree(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).unwrap();
    for entry in std::fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        let target = to.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            copy_tree(&entry.path(), &target);
        } else {
            std::fs::copy(entry.path(), target).unwrap();
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a real Pi install (PI_BIN), Node and python3"]
async fn real_pi_session_roots_and_payer_rows_survive_reattach() {
    let rig = rig_with_commit("012345678".into()).await;
    let payer_provider = Mock::start_script(
        &Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/pi-payer-provider.py"),
    );
    // Keep the listed head: its native journal must not be named in this manifest.
    let agent = crate::pi_hosted::sessions::prepare_agent(&rig.data, None).unwrap();
    std::fs::write(
        agent.join("models.json"),
        probe_models(payer_provider.1).to_string(),
    )
    .unwrap();
    std::fs::write(agent.join("settings.json"), json!({
        "defaultProvider":"probe", "defaultModel":"probe", "compaction":{"enabled":false}, "cacheWarming":"off"
    }).to_string()).unwrap();
    let auth = rig
        .home
        .join("auth/node_modules/@cortexkit/pi-anthropic-auth/index.js");
    std::fs::write(
        auth,
        include_str!("../../../../tests/fixtures/payer-billing-pi.mjs"),
    )
    .unwrap();
    let runner = open_tests::runner(&rig.f);
    let payer_dir = tempfile::tempdir().unwrap();
    let payer = crate::payer::Payer::open_declaring(payer_dir.path(), None, ["pi"].into()).unwrap();
    runner.enable_payer(payer.clone()).unwrap();
    let hosted = boot(&rig);
    let mut owner = crate::runner::stand_in::owner();
    owner.identity.harness = "pi".into();
    owner.identity.session = "ses_core_bound_conversation".into();
    owner.set_folder(rig.data.parent().unwrap().join("work"));
    let reference = owner.session_ref().unwrap();
    let roots_file = rig.data.join("pi/roots.json");
    let mut native = None;
    let mut prior_generation = None;
    let payer_rows = || {
        payer
            .store()
            .with_read(|conn| {
                conn.prepare(
                    "SELECT r.session, s.owner_principal, r.provider_response_id
                      FROM payer_record r LEFT JOIN payer_session s
                      ON (s.harness, s.session) = (r.harness, r.session)
                      WHERE r.harness = 'pi' ORDER BY r.seq",
                )?
                .query_map([], |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, Option<String>>(1)?,
                        row.get::<_, String>(2)?,
                    ))
                })?
                .collect::<rusqlite::Result<Vec<_>>>()
            })
            .unwrap()
    };
    for (index, prompt) in ["Roots sample first turn", "Roots sample after reattach"]
        .into_iter()
        .enumerate()
    {
        let mut send = json!({"send_id":format!("sample-{index}"), "prompt":prompt});
        if index == 0 {
            send["tools"] = json!([]);
            send["model"] = json!({"provider":"probe", "model":"probe"});
        }
        let turn = open_tests::went_out(&runner, &owner, &send).await;
        let end = ended(&runner, &owner, &turn["run_id"], 60).await;
        assert_eq!(end["state"], "completed", "{end}");
        until("the Pi call's payer row", 60, &rig.stderr, || {
            payer_rows().len() > index
        })
        .await;
        let record = runner.session(&reference).unwrap().unwrap();
        let host = record.host.as_ref().unwrap();
        assert_ne!(prior_generation.as_ref(), Some(&host.host.id.0));
        assert_eq!(
            native.get_or_insert(host.native_id.0.clone()),
            &host.native_id.0
        );
        let rows = payer_rows();
        assert_eq!(rows.len(), index + 1, "one row per call: {rows:?}");
        for (session, principal, response) in &rows {
            assert_eq!(session, &host.native_id.0);
            assert_eq!(principal.as_deref(), Some("prefrontal-core"));
            assert!(!response.is_empty());
        }
        if index == 0 {
            let deadline = Instant::now() + Duration::from_secs(60);
            loop {
                if runner
                    .park_host_generation(&reference, &record.key, &host.host.id.0)
                    .await
                    .unwrap()
                {
                    break;
                }
                assert!(Instant::now() < deadline, "Pi did not become parkable");
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            prior_generation = Some(host.host.id.0.clone());
        } else {
            assert_ne!(
                rows[0].2, rows[1].2,
                "the second row must describe the second call"
            );
            let mut document: Value =
                serde_json::from_slice(&std::fs::read(&roots_file).unwrap()).unwrap();
            assert_eq!(
                document["roots"].as_array().unwrap().len(),
                1,
                "only on-demand Pi is declared"
            );
            let raw = document.clone();
            let root = &mut document["roots"][0];
            let paths = record.launch.private_host_paths.as_ref().unwrap();
            assert_eq!(root["path"], json!(paths.session_dir));
            assert_eq!(root["session"], json!(host.native_id.0));
            assert_eq!(root["session_ref"], json!(reference));
            assert_eq!(root["owner_session"], json!(record.session));
            assert_eq!(root["owner_principal"], json!("prefrontal-core"));
            // Keep the real wire shape and fixed fake identities, not the scratch path
            // or the native and runner identifiers generated for this run.
            root["path"] = json!("/example/cortexkit/thalamus-harness/pi-sessions/0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef");
            root["session"] = json!("26e7281d-b7a2-4dec-a019-a523175d101d");
            root["session_ref"] = json!("pi-session-ref-example");
            let sample = format!("{}\n", serde_json::to_string_pretty(&document).unwrap());
            if let Some(folder) = std::env::var_os("THALAMUS_PI_ROOTS_SAMPLE_DIR") {
                let folder = PathBuf::from(folder);
                std::fs::create_dir_all(&folder).unwrap();
                std::fs::write(folder.join("roots.json"), &sample).unwrap();
                // The billing reader's end-to-end check also needs the session folder as
                // Pi left it, under the roots file whose ids match its journal header. The
                // turns ran against a stand-in model, so they hold no real conversation.
                let unedited = folder.join("unedited");
                copy_tree(Path::new(&paths.session_dir), &unedited.join("session"));
                std::fs::write(
                    unedited.join("roots.json"),
                    format!("{}\n", serde_json::to_string_pretty(&raw).unwrap()),
                )
                .unwrap();
            }
            assert_eq!(
                sample,
                include_str!("../../../../test-vectors/pi-session-roots-v1/roots.json")
            );
        }
    }
    hosted.shutdown().await;
}

/// Records Pi's cases of the reader sample sets `thalamus-read-cut-v2` and
/// `thalamus-display-cut-v2` (`record_cut_pages`), with the runner's cut off and on: a
/// session Pi starts on its first send calls `probe_no_properties`, whose reply is one
/// of the cut cases (`cut_case_reply`). Only the first stage is recorded, under both Pi
/// names of `thalamus-read-cut-v1` and `thalamus-display-cut-v1` (`pi-idle`, `pi-busy`),
/// each from a session of its own. Those v1 sets also restarted the module after the
/// turn, while the session was idle (`pi-idle`) or held a second turn (`pi-busy`); the
/// published v2 sets hold no restart stage, so none is made here. The restart after a plan
/// tool turn is checked by `real_pi_session_tool_turn_survives_module_restart`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a real Pi install (PI_BIN), Node and python3; records the cut sample sets"]
async fn real_pi_records_the_cut_sample_sets() {
    use crate::runner::test_fakes::{cut_case_reply, record_cut_pages};
    let model = json!({"provider": "probe", "model": "probe"});
    for cut in [false, true] {
        for busy in [false, true] {
            for case in ["bytes", "error", "lines"] {
                let host_case = format!("{}-{case}", if busy { "pi-busy" } else { "pi-idle" });
                let rig = rig().await;
                let (hosted, owner) = super::on_demand::start_sessions(&rig);
                let runner = open_tests::runner(&rig.f);
                runner.set_tool_result_cut_for_test(cut);
                let provider = open_tests::provider(&rig.f);
                let mut plan = open_tests::head_plan(false, false, false);
                provider.no_argument_probes(&mut plan, "aft");
                let key = ("aft".to_owned(), "probe_no_properties".to_owned());
                provider
                    .result_formats
                    .lock()
                    .unwrap()
                    .insert(key.clone(), "tool-result/v1".into());
                provider
                    .tool_replies
                    .lock()
                    .unwrap()
                    .insert(key, cut_case_reply(case));
                let turn = open_tests::went_out(
                    &runner,
                    &owner,
                    &json!({"send_id": "first", "prompt": format!("NO_PROPERTIES_PROBE {case}"),
                        "plan": plan, "model": model}),
                )
                .await;
                let end = ended(&runner, &owner, &turn["run_id"], 60).await;
                assert_eq!(end["state"], "completed", "{host_case}: {end}");
                record_cut_pages(&runner, &owner, &format!("{host_case}-first"), cut).await;
                drop((runner, provider));
                hosted.shutdown().await;
            }
        }
    }
}
