//! A daemon shutdown must not leave a server for the next start to launch a second one beside.
//! linux-kit.sh's restart-survival step and run-restart-survival.sh's macos list select these cases.
use super::held_hosts::{active, hosted_pi, live_opencode_servers, release_model};
use super::staging_cases::config;
use super::*;

impl Rig {
    pub(super) async fn stop_daemon(&mut self) {
        let daemon = self.daemon.as_mut().expect("the daemon runs");
        assert!(signal_child(daemon, TERM).unwrap());
        let deadline = Instant::now() + DAEMON_STOP;
        loop {
            if let Some(status) = daemon.try_wait().unwrap() {
                assert!(status.success(), "daemon shutdown: {status}");
                break;
            }
            assert!(Instant::now() < deadline, "daemon did not shut down");
            sleep(Duration::from_millis(50)).await;
        }
        self.daemon.take();
    }

    pub(super) async fn restart_daemon(&mut self) {
        assert!(
            self.daemon.is_none(),
            "stop the daemon before restarting it"
        );
        // Readiness must come from the new daemon and scope owner, never their old files.
        for path in ["runtime/subc-connection.json", "scope-owner.json"] {
            match std::fs::remove_file(self.root.join(path)) {
                Ok(()) => {}
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => panic!("remove stale {path}: {error}"),
            }
        }
        self.daemon = Some(Self::spawn_daemon(&self.root, &pinned_daemon_exe(), None));
        self.wait_for_module_hello().await;
    }
}

/// Compare the rig's executable census with every holder and keeper it recorded, and
/// the host censuses with their records. A missing keeper or an empty census is not proof
/// of cleanup, so every expected identity must be present and alive before the shutdown.
async fn census(
    rig: &Rig,
    data: &Path,
    oc: &HolderRecord,
    pi: &HolderRecord,
) -> Vec<ProcessIdentity> {
    let module = rig.module().await;
    let mut helpers = vec![module.clone()];
    let mut all = helpers.clone();
    for record in [oc, pi] {
        let held = held_processes(record);
        assert_eq!(
            held.len(),
            3,
            "holder, keeper and host required: {record:?}"
        );
        helpers.push(record.holder.identity.clone());
        helpers.push(record.keeper.as_ref().unwrap().identity.clone());
        all.extend(held);
    }
    helpers.sort_by_key(|identity| identity.pid);
    let running = || {
        let mut observed: Vec<_> = processes_running(&rig.module_exe)
            .into_iter()
            .map(|(identity, _)| identity)
            .collect();
        observed.sort_by_key(|identity| identity.pid);
        observed
    };
    // The process that launches a holder runs the module's program, too, and ends soon after.
    let deadline = Instant::now() + Duration::from_secs(15);
    let mut observed = running();
    while observed != helpers && Instant::now() < deadline {
        sleep(Duration::from_millis(100)).await;
        observed = running();
    }
    assert!(!observed.is_empty(), "the module census must not be empty");
    assert_eq!(observed, helpers, "unexpected module, holder or keeper");
    assert_eq!(
        live_opencode_servers(data),
        1,
        "exactly one OpenCode server"
    );
    rig.assert_pis(std::slice::from_ref(&pi.host.as_ref().unwrap().identity));
    for identity in &all {
        assert_eq!(
            read_identity(identity.pid).unwrap().as_ref(),
            Some(identity)
        );
        assert_eq!(
            identity.group, module.group,
            "outside containment: {identity:?}"
        );
    }
    eprintln!(
        "DAEMON_SHUTDOWN_CENSUS {}",
        json!({
            "module": module, "opencode2": held_processes(oc), "pi": held_processes(pi),
        })
    );
    all
}

fn model_requests(mock: &Mock, prompt: &str) -> usize {
    let response = Command::new("/usr/bin/curl")
        .args(["-fsS", &format!("http://127.0.0.1:{}/", mock.1)])
        .output()
        .unwrap();
    assert!(response.status.success());
    let captures: Value = serde_json::from_slice(&response.stdout).unwrap();
    captures["captures"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|capture| capture["body"].to_string().contains(prompt))
        .count()
}

async fn daemon_shutdown(declared_restart: bool) {
    let mock = Mock::start();
    let mut configuration = config(&mock);
    configuration["pi"] = pi_config()["pi"].clone();
    let mut rig = Rig::start("restart-survival-daemon-shutdown", configuration).await;
    let oc_session = "daemon-shutdown";
    let oc_run = active(&rig, &mock, "opencode2", oc_session, "oc-shutdown-held").await;
    let (data, oc) = rig.opencode_record().await;
    let (head, pi, pi_session) = hosted_pi(&rig, &mock, "demo").await;
    let pi_run = active(&rig, &mock, "pi", &pi_session, "pi-shutdown-held").await;
    let before = census(&rig, &data, &oc, &pi).await;
    assert_eq!(model_requests(&mock, "HOLD_TURN oc-shutdown-held"), 1);
    assert_eq!(model_requests(&mock, "HOLD_TURN pi-shutdown-held"), 1);

    if declared_restart {
        let mut control = rig.control().await;
        let intent = rpc(
            &mut control,
            1,
            json!({"op":"daemon.shutdown_intent", "intent":"restart"}),
        )
        .await;
        assert_eq!(intent["intent"], "restart", "{intent}");
        eprintln!("DAEMON_SHUTDOWN_INTENT {intent}");
    }
    rig.stop_daemon().await;
    let deadline = Instant::now() + DAEMON_STOP;
    while !before.iter().all(proven_gone) {
        assert!(
            Instant::now() < deadline,
            "containment survived daemon shutdown: {before:?}\n{}",
            logs(&rig.root)
        );
        sleep(Duration::from_millis(50)).await;
    }
    assert!(processes_running(&rig.module_exe).is_empty());
    assert_eq!(live_opencode_servers(&data), 0);
    // Its last line says that it closed its stores. A module that waited for the vault, which
    // ends with the service, used up its time or was killed before that.
    let log = logs(&rig.root);
    assert!(log.contains("harness module stopped"), "{log}");
    assert!(!log.contains("host_shutdown_budget_exhausted"), "{log}");
    rig.assert_pis(&[]);
    eprintln!("DAEMON_SHUTDOWN_GONE {}", json!(before.iter().map(|identity| json!({
        "recorded": identity, "observed": read_identity(identity.pid).unwrap(), "proven_gone": proven_gone(identity),
    })).collect::<Vec<_>>()));

    rig.restart_daemon().await;
    let deadline = Instant::now() + MODULE_START;
    let new_oc = loop {
        let (new_data, record) = rig.opencode_record().await;
        assert_eq!(
            new_data, data,
            "restart must reopen the same module data folder"
        );
        if record.holder.identity != oc.holder.identity {
            break record;
        }
        assert!(
            Instant::now() < deadline,
            "no fresh OpenCode server after daemon shutdown: {}",
            logs(&rig.root)
        );
        sleep(Duration::from_millis(100)).await;
    };
    // The holder attaches before the server publishes its host-inventory record.
    while live_opencode_servers(&data) != 1 {
        assert!(
            Instant::now() < deadline,
            "restart did not publish exactly one OpenCode server: {}",
            logs(&rig.root)
        );
        sleep(Duration::from_millis(100)).await;
    }
    let new_pi = head
        .until("a fresh Pi after daemon shutdown", 60, |record| {
            record.holder.identity != pi.holder.identity
                && record.highest_generation > 0
                && record.host.is_some()
        })
        .await;
    let after = census(&rig, &data, &new_oc, &new_pi).await;
    assert!(before.iter().all(proven_gone));
    assert!(after.iter().all(|identity| !before.contains(identity)));
    for (harness, session, run, prompt) in [
        (
            "opencode2",
            oc_session,
            oc_run.as_str(),
            "HOLD_TURN oc-shutdown-held",
        ),
        (
            "pi",
            pi_session.as_str(),
            pi_run.as_str(),
            "HOLD_TURN pi-shutdown-held",
        ),
    ] {
        let deadline = Instant::now() + MODULE_START;
        while model_requests(&mock, prompt) < 2 {
            assert!(
                Instant::now() < deadline,
                "{harness} did not request the cut step again: {}",
                logs(&rig.root)
            );
            sleep(Duration::from_millis(100)).await;
        }
        // The mock has one release flag shared by both replies. Keep releasing until
        // this run finishes, in case the other reply consumed the first release.
        let status = loop {
            let status = rig
                .session_call_for(harness, session, "run.status", json!({"run_id":run}))
                .await;
            match status["state"].as_str() {
                Some("completed") => break status,
                Some("paused") => {
                    assert_eq!(status["awaits"]["party"], "runner", "{status}");
                    assert_eq!(status["awaits"]["reason"], "restart", "{status}");
                }
                Some("active") => (),
                _ => panic!("the cut run did not continue: {status}"),
            }
            assert!(
                Instant::now() < deadline,
                "{harness} did not finish its resumed run: {status}\n{}",
                logs(&rig.root)
            );
            release_model(&mock);
            sleep(Duration::from_millis(100)).await;
        };
        let result = rig
            .session_call_for(harness, session, "run.result", json!({"run_id":run}))
            .await;
        eprintln!(
            "DAEMON_SHUTDOWN_RUN {}",
            json!({"declared_restart":declared_restart,"harness":harness,"run_id":run,"status":status,"result":result})
        );
        assert_eq!(result["state"], "completed", "{result}");
        assert_eq!(result["final_message"]["text"], "PROBE_DONE", "{result}");
        assert_eq!(status["state"], result["state"]);
        assert_eq!(status["reason"], result["reason"]);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs the pinned daemon and real OpenCode 2, Claude Code and Pi; linux-kit.sh's restart-survival step stages them"]
async fn a_daemon_shutdown_inside_a_restart_window_leaves_no_held_process_or_open_run() {
    daemon_shutdown(true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs the pinned daemon and real OpenCode 2, Claude Code and Pi; linux-kit.sh's restart-survival step stages them"]
async fn a_daemon_shutdown_outside_a_restart_window_leaves_no_held_process_or_open_run() {
    daemon_shutdown(false).await;
}
