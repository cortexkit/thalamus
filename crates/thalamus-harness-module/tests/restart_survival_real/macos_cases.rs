//! Real macOS process-group/NOTE_EXIT cases. All hosts and the supervising daemon are real;
//! only the model service and the core's scope/plan owner are private stand-ins.

use super::*;
#[cfg(all(feature = "runner-crash-hooks", debug_assertions))]
use std::os::unix::fs::PermissionsExt;

fn model_snapshot(mock: &Mock) -> Value {
    let output = Command::new("/usr/bin/curl")
        .args(["-fsS", &format!("http://127.0.0.1:{}/", mock.1)])
        .output()
        .unwrap();
    assert!(output.status.success());
    serde_json::from_slice(&output.stdout).unwrap()
}

async fn saw_model(mock: &Mock, marker: &str) {
    let deadline = Instant::now() + MODULE_START;
    while !model_snapshot(mock)["captures"]
        .to_string()
        .contains(marker)
    {
        assert!(Instant::now() < deadline, "model did not receive {marker}");
        sleep(Duration::from_millis(50)).await;
    }
}

pub(super) fn release_model(mock: &Mock) {
    assert!(Command::new("/usr/bin/curl")
        .args([
            "-fsS",
            "-X",
            "POST",
            &format!("http://127.0.0.1:{}/release", mock.1)
        ])
        .status()
        .unwrap()
        .success());
}

pub(super) async fn settled(rig: &Rig, harness: &str, session: &str, run: &str) -> Value {
    let deadline = Instant::now() + MODULE_START;
    loop {
        let result = rig
            .session_call_for(harness, session, "run.status", json!({"run_id":run}))
            .await;
        if !matches!(result["state"].as_str(), Some("active" | "pending")) {
            return result;
        }
        assert!(
            Instant::now() < deadline,
            "run stayed open: {result}\n{}",
            logs(&rig.root)
        );
        sleep(Duration::from_millis(100)).await;
    }
}

pub(super) async fn hosted_pi(rig: &Rig, mock: &Mock, name: &str) -> (Head, HolderRecord, String) {
    let data = rig.module_data().await;
    let head = rig.add_head(&data, mock, name);
    let before = head.running().await;
    let header: Value = serde_json::from_str(
        std::fs::read_to_string(&before.pi.as_ref().unwrap().session_file)
            .unwrap()
            .lines()
            .next()
            .unwrap(),
    )
    .unwrap();
    let session = header["id"].as_str().unwrap().to_owned();
    let deadline = Instant::now() + MODULE_START;
    loop {
        let stored = rig
            .session_call_for("pi", &session, "session.head", json!({}))
            .await;
        if stored.get("first_ordinal").is_some_and(Value::is_number) {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "Pi head was not stored: {stored}"
        );
        sleep(Duration::from_millis(100)).await;
    }
    rig.session_call_for(
        "pi",
        &session,
        "session.adopt",
        json!({"send_id":"adopt", "plan":no_tools_plan()}),
    )
    .await;
    (head, before, session)
}

fn descriptor_resources(pid: u32, output_only: bool) -> Vec<String> {
    let mut command = Command::new("/usr/sbin/lsof");
    command.args(["-nP", "-a", "-p", &pid.to_string(), "-Ffn"]);
    if output_only {
        command.args(["-d", "1,2"]);
    }
    let output = command.output().unwrap();
    assert!(
        output.status.success(),
        "lsof {pid}: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let resources: Vec<_> = String::from_utf8_lossy(&output.stdout)
        .lines()
        .filter_map(|line| line.strip_prefix('n').map(str::to_owned))
        .collect();
    assert!(
        !resources.is_empty(),
        "lsof did not name the selected descriptors for {pid}: {output:?}"
    );
    resources
}

#[cfg(all(feature = "runner-crash-hooks", debug_assertions))]
fn stored_run(data: &Path, run: &str) -> Value {
    let connection = rusqlite::Connection::open_with_flags(
        data.join("store.db"),
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .unwrap();
    let raw: String = connection
        .query_row(
            "SELECT record FROM harness_runner_run WHERE run_id=?1",
            [run],
            |row| row.get(0),
        )
        .unwrap();
    serde_json::from_str(&raw).unwrap()
}

#[cfg(feature = "test-support")]
async fn gone_within_ladder(identity: ProcessIdentity, stopped_at: Instant) {
    let bound = thalamus_host_supervisor::KEEPER_GRACE
        + thalamus_host_supervisor::REAP_MARGIN
        + thalamus_host_supervisor::NOTICE_MARGIN;
    let interval = Duration::from_millis(50);
    loop {
        let gone = proven_gone(&identity);
        assert!(
            stopped_at.elapsed() <= bound + interval,
            "Claude PID survived the production ladder bound: {identity:?}; read={:?}, state={:?}",
            read_identity(identity.pid),
            process_state(identity.pid)
        );
        if gone {
            break;
        }
        sleep(interval).await;
    }
}

#[cfg(feature = "test-support")]
fn claude_identity(record: &Path) -> ProcessIdentity {
    let record: Value = serde_json::from_slice(&std::fs::read(record).unwrap()).unwrap();
    serde_json::from_value(record["process"].clone()).unwrap()
}

fn same_containment_and_private_outputs(module: &ProcessIdentity, record: &HolderRecord) {
    let outputs = descriptor_resources(module.pid, true);
    let sid = unsafe { libc::getsid(module.pid as i32) };
    assert!(sid > 1);
    for identity in held_processes(record) {
        assert_eq!(read_identity(identity.pid).unwrap(), Some(identity.clone()));
        assert_eq!(
            identity.group, module.group,
            "process left the module group: {identity:?}"
        );
        assert_eq!(
            unsafe { libc::getsid(identity.pid as i32) },
            sid,
            "process left the module session"
        );
        for resource in descriptor_resources(identity.pid, false) {
            assert!(
                !outputs.contains(&resource),
                "{identity:?} inherited module output {resource}"
            );
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "macOS: pinned daemon, OpenCode 2.2.3, Pi 1.5.0, Claude Code 2.1.318"]
async fn macos_module_kill_keeps_opencode_and_pi_turns_and_process_topology() {
    for harness in ["opencode2", "pi"] {
        let mock = Mock::start();
        let rig = Rig::start(
            "macos-mid-turn",
            if harness == "pi" {
                pi_config()
            } else {
                config(&mock)
            },
        )
        .await;
        let (head, before, session) = if harness == "pi" {
            let (head, record, session) = hosted_pi(&rig, &mock, "survives").await;
            (Some(head), record, session)
        } else {
            prime_opencode(&rig, "survives").await;
            (None, rig.opencode_record().await.1, "survives".into())
        };
        let module = rig.module().await;
        same_containment_and_private_outputs(&module, &before);
        let run = active(&rig, &mock, harness, &session, "surviving-turn").await;
        let paused = PausedModel::new(&mock);
        assert!(signal_process(&module, KILL).unwrap());
        rig.module_other_than(Some(&module)).await;
        let deadline = Instant::now() + MODULE_START;
        let after = loop {
            let record = if let Some(head) = &head {
                head.record().unwrap()
            } else {
                rig.opencode_record().await.1
            };
            if record.highest_generation > before.highest_generation {
                break record;
            }
            assert!(
                Instant::now() < deadline,
                "holder was not adopted\n{}",
                logs(&rig.root)
            );
            sleep(Duration::from_millis(100)).await;
        };
        assert_eq!(after.holder.identity, before.holder.identity);
        assert_eq!(after.host, before.host);
        for identity in held_processes(&before) {
            assert_eq!(read_identity(identity.pid).unwrap(), Some(identity));
        }
        assert_eq!(
            rig.session_call_for(harness, &session, "run.status", json!({"run_id":run}))
                .await["state"],
            "active"
        );
        drop(paused);
        release_model(&mock);
        assert_eq!(
            settled(&rig, harness, &session, &run).await["state"],
            "completed"
        );
        assert_eq!(
            rig.session_call_for(harness, &session, "run.result", json!({"run_id":run}))
                .await["state"],
            "completed"
        );
        let captures = model_snapshot(&mock);
        assert_eq!(
            captures["captures"]
                .as_array()
                .unwrap()
                .iter()
                .filter(|entry| entry["body"].to_string().contains("surviving-turn"))
                .count(),
            1,
            "turn was resent: {captures}"
        );
        let health = rig
            .health_until("health after adoption", 30, |_| true)
            .await;
        assert!(!orphans(&health).contains(&u64::from(before.host.as_ref().unwrap().identity.pid)));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "macOS: pinned daemon and real accepted hosts"]
async fn macos_holder_loss_waits_for_the_paused_keeper_to_prove_the_host_gone() {
    let mock = Mock::start();
    let rig = Rig::start("macos-holder-loss", config(&mock)).await;
    prime_opencode(&rig, "lost-holder").await;
    let before = rig.opencode_record().await.1;
    let module = rig.module().await;
    let run = active(&rig, &mock, "opencode2", "lost-holder", "keeper-cut").await;
    let keeper = &before.keeper.as_ref().unwrap().identity;
    let host = &before.host.as_ref().unwrap().identity;
    assert!(signal_process(keeper, libc::SIGSTOP).unwrap());
    struct Continue(ProcessIdentity);
    impl Drop for Continue {
        fn drop(&mut self) {
            let _ = signal_process(&self.0, libc::SIGCONT);
        }
    }
    let paused = Continue(keeper.clone());
    assert!(signal_process(&before.holder.identity, KILL).unwrap());
    rig.health_until("lost holder named unknown", 30, |health| {
        health["status"]
            .as_str()
            .is_some_and(|status| status.eq_ignore_ascii_case("degraded"))
            && health.to_string().to_lowercase().contains("unknown")
    })
    .await;
    assert_eq!(read_identity(host.pid).unwrap(), Some(host.clone()));
    assert_eq!(
        rig.session_call("lost-holder", "run.status", json!({"run_id":run}))
            .await["state"],
        "active",
        "holder death alone sealed the run"
    );
    drop(paused);
    let deadline = Instant::now() + MODULE_START;
    while !proven_gone(host) || !proven_gone(keeper) {
        assert!(
            Instant::now() < deadline,
            "NOTE_EXIT keeper left its host alive: {before:?}"
        );
        sleep(Duration::from_millis(50)).await;
    }
    let result = settled(&rig, "opencode2", "lost-holder", &run).await;
    assert_eq!(result["state"], "interrupted", "{result}");
    assert_eq!(result["reason"], "holder_lost", "{result}");
    assert_eq!(
        read_identity(module.pid).unwrap(),
        Some(module),
        "keeper signalled the module group"
    );
    let sent = rig.session_call("lost-holder", "session.send", json!({"prompt":"READY", "send_id":"fresh", "model":{"provider":"probe","model":"probe"}})).await;
    assert_eq!(
        settled(
            &rig,
            "opencode2",
            "lost-holder",
            sent["run_id"].as_str().unwrap()
        )
        .await["state"],
        "completed"
    );
    assert_ne!(
        rig.opencode_record().await.1.holder.identity,
        before.holder.identity
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "macOS: pinned daemon and real accepted hosts"]
async fn macos_fork_ask_in_flight_finishes_after_module_kill_without_model_error() {
    let mock = Mock::start();
    let rig = std::sync::Arc::new(Rig::start("macos-fork-recovery", config(&mock)).await);
    prime_opencode(&rig, "fork-parent").await;
    let fork = rig
        .session_call("fork-parent", "session.fork_prepare", json!({}))
        .await;
    let fork = fork["fork_id"].as_str().unwrap().to_owned();
    let params = json!({"fork_id":fork, "ask_id":"surviving-ask", "question":"HOLD_TURN surviving-fork-question"});
    let pending = {
        let rig = rig.clone();
        let params = params.clone();
        tokio::spawn(async move {
            rig.session_attempt("opencode2", "fork-parent", "session.fork_ask", params)
                .await
        })
    };
    saw_model(&mock, "surviving-fork-question").await;
    let paused = PausedModel::new(&mock);
    let before = rig.opencode_record().await.1;
    let module = rig.module().await;
    assert!(signal_process(&module, KILL).unwrap());
    pending.abort();
    let _ = pending.await;
    rig.module_other_than(Some(&module)).await;
    drop(paused);
    release_model(&mock);
    let answer = rig
        .session_call("fork-parent", "session.fork_ask", params)
        .await;
    assert!(answer.to_string().contains("PROBE_DONE"), "{answer}");
    assert!(!answer.to_string().contains("model_error"), "{answer}");
    assert_eq!(rig.opencode_record().await.1.host, before.host);
    let read = rig
        .session_call(
            "fork-parent",
            "session.read",
            json!({"from_ordinal":1,"limit":100}),
        )
        .await;
    assert!(!read.to_string().contains("model_error"), "{read}");
    let captures = model_snapshot(&mock);
    assert_eq!(
        captures["captures"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|entry| entry["body"]
                .to_string()
                .contains("surviving-fork-question"))
            .count(),
        1,
        "fork was resent: {captures}"
    );
}

#[cfg(all(feature = "runner-crash-hooks", debug_assertions))]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "macOS: pinned daemon/hosts and debug runner-crash-hooks"]
async fn macos_control_eof_seals_and_stops_real_hosts_without_a_drain_notice() {
    let mock = Mock::start();
    let rig = Rig::start("macos-control-eof", config(&mock)).await;
    prime_opencode(&rig, "terminal-eof").await;
    let (data, before) = rig.opencode_record().await;
    let run = active(&rig, &mock, "opencode2", "terminal-eof", "eof-turn").await;
    let module = rig.module().await;
    let marker = data.join("runner-close-control.trigger");
    std::fs::write(&marker, serde_json::to_vec(&module).unwrap()).unwrap();
    std::fs::set_permissions(&marker, std::fs::Permissions::from_mode(0o600)).unwrap();
    let deadline = Instant::now() + Duration::from_secs(25);
    for identity in held_processes(&before) {
        while !proven_gone(&identity) {
            assert!(
                Instant::now() < deadline,
                "control EOF left {identity:?} alive"
            );
            sleep(Duration::from_millis(50)).await;
        }
    }
    let stored = stored_run(&data, &run);
    assert_eq!(
        stored["state"], "interrupted",
        "EOF did not seal before the next start: {stored}"
    );
    assert_eq!(stored["reason"], "runner_shutdown", "{stored}");
    assert_eq!(
        read_record(&record_path(&holders_dir(&data), "opencode2"))
            .unwrap()
            .unwrap()
            .exit_reason,
        Some(ExitReason::Stopped)
    );
    // EOF is a clean module exit, not a SIGKILL; explicitly start it to read the result.
    rig.set_enabled(false).await;
    no_module(&rig, 60).await;
    rig.set_enabled(true).await;
    rig.module().await;
    shutdown_result(&rig, "opencode2", "terminal-eof", &run).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "macOS: pinned daemon and real accepted hosts"]
async fn macos_disable_after_recovered_crash_seals_active_turn_before_stopping_hosts() {
    let mock = Mock::start();
    let rig = Rig::start("macos-disable", config(&mock)).await;
    prime_opencode(&rig, "terminal-disable").await;
    let before = rig.opencode_record().await.1;
    let run = active(&rig, &mock, "opencode2", "terminal-disable", "disable-turn").await;
    let paused = PausedModel::new(&mock);
    let module = rig.module().await;
    assert!(signal_process(&module, KILL).unwrap());
    rig.module_other_than(Some(&module)).await;
    let recovered = rig
        .session_call("terminal-disable", "run.status", json!({"run_id":run}))
        .await;
    assert_eq!(
        recovered["state"], "active",
        "the disable must cut an active recovered run: {recovered}"
    );
    let adopted = rig.opencode_record().await.1;
    assert_eq!(adopted.holder.identity, before.holder.identity);
    assert!(adopted.highest_generation > before.highest_generation);
    for identity in held_processes(&before) {
        assert_eq!(
            read_identity(identity.pid).unwrap(),
            Some(identity),
            "the crash replaced a process before the terminal disable"
        );
    }
    rig.set_enabled(false).await;
    no_module(&rig, 60).await;
    for identity in held_processes(&before) {
        assert!(proven_gone(&identity), "disable left {identity:?} alive");
    }
    drop(paused);
    rig.set_enabled(true).await;
    rig.module().await;
    shutdown_result(&rig, "opencode2", "terminal-disable", &run).await;
    let sent = rig.session_call("terminal-disable", "session.send", json!({"prompt":"READY", "send_id":"after-disable", "model":{"provider":"probe","model":"probe"}})).await;
    assert_eq!(
        settled(
            &rig,
            "opencode2",
            "terminal-disable",
            sent["run_id"].as_str().unwrap()
        )
        .await["state"],
        "completed"
    );
    assert_ne!(
        rig.opencode_record().await.1.holder.identity,
        before.holder.identity
    );
}

/// The real, unpaused Claude must exit within the production ladder deadline. The
/// separate barrier uses an owned earlier identity: stopping both real actors did
/// not keep them alive across module-only SIGKILL, even when the daemon preserved
/// the module's process group across replacement.
/// The measured supervisor PID 555 (kernel start 1794422243:892468) and Claude
/// PID 556 (kernel start 1794422243:896807) were stopped (T) at the cut, sleeping
/// (S) 55 ms later, and absent 603 ms later; the same daemon and process group 532
/// survived. The test's SIGCONT-on-drop pause
/// guards lived in the parent test future past replacement, not in the killed
/// module. Neither the daemon's crash-carry path nor the supervisor's module-death
/// handler has an explicit Unix SIGCONT. macOS sends SIGHUP then SIGCONT when a
/// process group becomes orphaned with stopped members; preserving the process
/// group alone does not preserve a deliberate SIGSTOP across that transition.
/// The full observations are kept in
/// `.cortexkit/internal-docs/investigations/restart-survival-macos-paused-exit.md`.
#[cfg(feature = "test-support")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "macOS: pinned daemon/Claude Code and test-support stand-in gateway"]
async fn macos_claude_code_module_kill_stops_the_old_pid_before_resume() {
    use std::io::BufRead;
    let out = scratch::scratch("macos-claude-model");
    // This core offers no tools. The stand-in otherwise labels a tool-free request
    // as a side probe and bypasses its explicitly named hold script.
    let script = repo().join("probes/claude-code-linux/standin.py");
    let mut child = Command::new("python3")
        .arg("-c").arg(format!(
            "import json,runpy,sys\nsys.path.insert(0,{spike:?})\nimport standin\noriginal=standin.classify\nstandin.classify=lambda body: 'main' if original(body)=='side' and '[[script:' in json.dumps(body.get('messages',[])) else original(body)\nsys.argv=[{script:?}]+sys.argv[1:]\nrunpy.run_path({script:?},run_name='__main__')",
            spike=repo().join("probes/claude-code-spike"),
        ))
        .arg("--out")
        .arg(&out)
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut port = String::new();
    std::io::BufReader::new(child.stdout.take().unwrap())
        .read_line(&mut port)
        .unwrap();
    let mock = Mock(child, port.trim().parse().unwrap());
    let rig=Rig::start_with_env("macos-claude-kill", json!({"claude_code":{
        "executable":staged("THALAMUS_CLAUDE_CODE_BIN", "Claude Code 2.1.318"), "version":"2.1.318",
        "plugin":repo().join("claude-code-plugin/thalamus"),
    }}), json!({"THALAMUS_TEST_CLAUDE_CODE_UPSTREAM":format!("127.0.0.1:{}", mock.1)})).await;
    let sent = rig
        .session_call_for(
            "claude-code",
            "claude-cut",
            "session.send",
            json!({
                "prompt":"[[script:cc-hold]] held before module death", "send_id":"claude-before",
                "model":{"provider":"anthropic","model":"claude-haiku-5-5"}, "plan":no_tools_plan(),
            }),
        )
        .await;
    let run = sent["run_id"].as_str().unwrap();
    let deadline = Instant::now() + MODULE_START;
    let requests = out.join("requests.jsonl");
    loop {
        if std::fs::read_to_string(&requests)
            .unwrap_or_default()
            .contains("held before module death")
        {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "Claude Code did not reach private model\n{}",
            logs(&rig.root)
        );
        sleep(Duration::from_millis(100)).await;
    }
    let record = find_file(&rig.root.join("data"), "launch-identity.json", 8)
        .expect("durable Claude identity before START");
    let launch: Value = serde_json::from_slice(&std::fs::read(&record).unwrap()).unwrap();
    let before: ProcessIdentity = serde_json::from_value(launch["process"].clone()).unwrap();
    assert_eq!(read_identity(before.pid).unwrap(), Some(before.clone()));
    let module = rig.module().await;
    assert_eq!(
        rig.session_call_for(
            "claude-code",
            "claude-cut",
            "run.status",
            json!({"run_id":run})
        )
        .await["state"],
        "active",
        "the Claude cut must occur during the held request"
    );
    assert_eq!(before.group, module.group);
    assert_eq!(unsafe { libc::getsid(before.pid as i32) }, unsafe {
        libc::getsid(module.pid as i32)
    });
    let outputs = descriptor_resources(module.pid, true);
    assert!(descriptor_resources(before.pid, false)
        .iter()
        .all(|resource| !outputs.contains(resource)));
    let killed_at = Instant::now();
    assert!(signal_process(&module, KILL).unwrap());
    let stopped = tokio::spawn(gone_within_ladder(before.clone(), killed_at));
    rig.module_other_than(Some(&module)).await;
    let result = settled(&rig, "claude-code", "claude-cut", run).await;
    stopped.await.unwrap();
    assert_eq!(result["state"], "interrupted", "{result}");
    assert_eq!(result["reason"], "runner_crash", "{result}");
    assert!(
        proven_gone(&before),
        "earlier Claude Code was not proven gone within its ladder: {before:?}"
    );
    std::fs::write(out.join("release-hold"), b"release").unwrap();

    // A recorded earlier identity must remain live long enough for the replacement
    // to reach the barrier. This real process is owned by the test, not discovered
    // from a process-table sweep, and no further module kill can resume or kill it.
    let replacement = rig.module().await;
    let mut command = Command::new("/bin/sleep");
    command
        .arg("120")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    let group = i32::try_from(replacement.group).unwrap();
    assert!(group > 1);
    std::os::unix::process::CommandExt::process_group(&mut command, group);
    let mut earlier = macos::FixtureChild(
        thalamus_harness::process_identity::OwnedChild::spawn(&mut command).unwrap(),
    );
    let earlier_identity = earlier.0.process().identity().clone();
    assert_eq!(earlier_identity.group, replacement.group);
    std::fs::write(
        &record,
        serde_json::to_vec(&json!({"version":1,"process":earlier_identity})).unwrap(),
    )
    .unwrap();
    let requests_before = std::fs::read_to_string(&requests).unwrap().lines().count();
    let resume = json!({
        "prompt":"[[script:plain]] resume after module death", "send_id":"claude-after",
        "model":{"provider":"anthropic","model":"claude-haiku-5-5"},
    });
    let next = rig
        .session_call_for("claude-code", "claude-cut", "session.send", resume.clone())
        .await;
    assert_eq!(
        read_identity(earlier_identity.pid).unwrap(),
        Some(earlier_identity.clone()),
        "the barrier send must precede the owned earlier identity's exit"
    );
    let deadline = Instant::now() + MODULE_START;
    loop {
        let launched = claude_identity(&record);
        let earlier_live =
            read_identity(earlier_identity.pid).unwrap() == Some(earlier_identity.clone());
        assert!(launched == earlier_identity || !earlier_live,
            "resume overlapped the recorded earlier identity: old={earlier_identity:?}, new={launched:?}, old_present={earlier_live}, new_present={}",
            read_identity(launched.pid).unwrap() == Some(launched.clone()));
        let health = rig
            .health_until("health while an earlier identity is live", 30, |_| true)
            .await;
        if health
            .to_string()
            .contains(&format!("earlier process {}", earlier_identity.pid))
        {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "no barrier wait or launch observed: {health}"
        );
        sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(claude_identity(&record), earlier_identity);
    assert_eq!(
        std::fs::read_to_string(&requests).unwrap().lines().count(),
        requests_before,
        "a model request escaped before the earlier identity was proven gone"
    );
    assert_eq!(next["state"], "pending", "{next}");
    assert!(
        next["run_id"].is_null(),
        "a held send must not claim a started run: {next}"
    );
    earlier.0.kill().unwrap();
    earlier.0.wait().unwrap();
    assert!(proven_gone(&earlier_identity));
    let deadline = Instant::now() + MODULE_START;
    let resumed = loop {
        let receipt = rig
            .session_call_for("claude-code", "claude-cut", "session.send", resume.clone())
            .await;
        if let Some(run) = receipt["run_id"].as_str() {
            break run.to_owned();
        }
        assert_eq!(receipt["state"], "pending", "{receipt}");
        assert!(
            Instant::now() < deadline,
            "the held send never named its run: {receipt}"
        );
        sleep(Duration::from_millis(100)).await;
    };
    assert_eq!(
        settled(&rig, "claude-code", "claude-cut", &resumed).await["state"],
        "completed"
    );
    let after: Value = serde_json::from_slice(&std::fs::read(&record).unwrap()).unwrap();
    assert_ne!(after["process"], launch["process"]);
    assert_ne!(claude_identity(&record), earlier_identity);
    let captures = std::fs::read_to_string(&requests).unwrap();
    assert_eq!(
        captures
            .lines()
            .filter(|line| {
                let row: Value = serde_json::from_str(line).unwrap();
                row["kind"] == "main"
                    && row["body"]
                        .to_string()
                        .contains("resume after module death")
            })
            .count(),
        1,
        "the held send reached the model more than once"
    );
    let last: Value = serde_json::from_str(captures.lines().last().unwrap()).unwrap();
    assert!(
        last.to_string().contains("held before module death")
            && last.to_string().contains("resume after module death"),
        "--resume lost the first user turn: {last}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "macOS: two signed compatible release cards, pinned daemon/ck and real hosts"]
async fn macos_compatible_swap_keeps_the_old_pin_until_its_keeper_stops_its_host() {
    let current = staged("THALAMUS_STAGING_MODULE_BIN", "signed current release card");
    let next = staged(
        "THALAMUS_STAGING_NEXT_BIN",
        "distinct signed compatible card",
    );
    assert_ne!(
        revision(&current, &scratch::scratch("current-version")),
        revision(&next, &scratch::scratch("next-version"))
    );
    let mock = Mock::start();
    let rig = Rig::start_binary(
        "macos-compatible-swap",
        pi_config(),
        json!({}),
        Some(current),
    )
    .await;
    let (head, before, session) = hosted_pi(&rig, &mock, "old-build").await;
    assert!(before.pin.is_file());
    let run = active(&rig, &mock, "pi", &session, "compatible-swap-turn").await;
    let paused = PausedModel::new(&mock);
    // The next build's Pi extension, unchanged, where a staged card places it. At the
    // restart the outgoing instance asks the next build whether it can adopt each held
    // host, and a build that can't measure its own extension answers no, which stops
    // the hosts.
    let data = rig.module_data().await;
    let extension = extension_for(&data, &next, &rig.root.join("versions/next"));
    copy_tree(&repo().join("pi-extension/thalamus"), &extension);
    rig.fleet_place(&next, "compatible", "none", "restart")
        .await;
    let after = head
        .until("replacement module to adopt old holder", 60, |record| {
            record.highest_generation > before.highest_generation
        })
        .await;
    assert_eq!(after.holder.identity, before.holder.identity);
    assert_eq!(after.host, before.host);
    assert_eq!(after.launch_digest, before.launch_digest);
    assert_eq!(
        rig.session_call_for("pi", &session, "run.status", json!({"run_id":run}))
            .await["state"],
        "active"
    );
    assert!(
        before.pin.is_file(),
        "live old keeper's pin removed during compatible placement"
    );
    drop(paused);
    release_model(&mock);
    assert_eq!(
        settled(&rig, "pi", &session, &run).await["state"],
        "completed"
    );
    let late = rig.add_head(&data, &mock, "new-build");
    let new = late.running().await;
    assert_ne!(new.pin, before.pin);
    assert_ne!(new.holder.exe_digest, before.holder.exe_digest);
    assert!(
        before.pin.is_file(),
        "new holder launch unlinked a live old-build keeper"
    );
    assert!(new.pin.is_file());
    assert!(signal_process(&before.holder.identity, KILL).unwrap());
    let deadline = Instant::now() + MODULE_START;
    for identity in [
        &before.keeper.as_ref().unwrap().identity,
        &before.host.as_ref().unwrap().identity,
    ] {
        while !proven_gone(identity) {
            assert!(
                Instant::now() < deadline,
                "old-build keeper did not stop its host from retained pin"
            );
            sleep(Duration::from_millis(50)).await;
        }
    }
    assert_eq!(
        read_identity(new.host.as_ref().unwrap().identity.pid).unwrap(),
        Some(new.host.unwrap().identity)
    );
}
