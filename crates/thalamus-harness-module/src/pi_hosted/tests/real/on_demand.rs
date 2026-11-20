use super::*;
use crate::runner::SessionRecord;
use std::sync::Arc;

fn start_sessions(rig: &Rig) -> (Hosted, crate::runner::Binding) {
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

fn journal(session: &SessionRecord) -> PathBuf {
    session
        .launch
        .private_host_paths
        .as_ref()
        .unwrap()
        .session_dir
        .join("session.jsonl")
}

fn pi_identity(
    rig: &Rig,
    session: &SessionRecord,
) -> thalamus_harness::process_identity::ProcessIdentity {
    let paths = session.launch.private_host_paths.as_ref().unwrap();
    let path = crate::holder::record::record_path(
        &crate::holder::holders_dir(&rig.data),
        &paths.holder_id,
    );
    crate::holder::record::read_record(&path)
        .unwrap()
        .unwrap()
        .host
        .unwrap()
        .identity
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
            "model": {"provider": "probe", "model": "probe"}
        }),
    )
    .await;
    let session = runner.session(&reference).unwrap().unwrap();
    #[cfg(target_os = "linux")]
    report_attach_time(&rig, &session);
    let end = ended(&runner, &owner, &sent["run_id"], 30).await;
    assert_eq!(end["state"], "completed", "{end}");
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
