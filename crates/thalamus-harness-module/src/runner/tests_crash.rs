//! The test-only crash points used by the llm-runner conformance probe.
//!
//! A normal build must ignore `THALAMUS_RUNNER_CRASH_DIR` completely, even when it
//! names a correctly armed directory. A build with the `runner-crash-hooks` feature
//! must stop at exactly the armed point, after that point's durable write and before
//! anything later. Both properties are checked on a separate child process running
//! [`crash_probe_send`], because an armed point stops the whole process it runs in.
use super::*;
use std::{
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    time::{Duration, Instant},
};

/// Spelled out here because a normal build has no constant for it.
const CRASH_DIR: &str = "THALAMUS_RUNNER_CRASH_DIR";
/// Tells the child probe where its store lives.
const CHILD_ROOT: &str = "THALAMUS_RUNNER_CRASH_CHILD_ROOT";
const PROBE: &str = "runner::tests::crash_points::crash_probe_send";
const WAIT: Duration = Duration::from_secs(60);

/// A scratch root whose `crash` directory is armed at `point`, with `mode`.
fn armed(point: &str, mode: u32) -> tempfile::TempDir {
    let root = tempfile::tempdir().unwrap();
    let crash = root.path().join("crash");
    std::fs::create_dir(&crash).unwrap();
    std::fs::write(crash.join("arm"), point).unwrap();
    std::fs::set_permissions(&crash, std::fs::Permissions::from_mode(mode)).unwrap();
    root
}

fn spawn_probe(root: &Path) -> Child {
    Command::new(std::env::current_exe().unwrap())
        .args(["--exact", PROBE, "--nocapture", "--test-threads=1"])
        .env(CRASH_DIR, root.join("crash"))
        .env(CHILD_ROOT, root)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap()
}

/// Wait for the probe to exit on its own and require that it passed. A probe that
/// stopped itself never exits, so the wait is bounded and the probe is killed.
fn expect_probe_passes(mut child: Child) {
    let deadline = Instant::now() + WAIT;
    while child.try_wait().unwrap().is_none() {
        if Instant::now() > deadline {
            child.kill().unwrap();
            child.wait().unwrap();
            panic!("the probe never finished: the runner stopped at a crash point");
        }
        std::thread::sleep(Duration::from_millis(25));
    }
    let output = child.wait_with_output().unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        output.status.success() && stdout.contains("1 passed"),
        "{stdout}\n{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

/// One owner admission on a store under the parent's root (or a scratch root when
/// run on its own). The send must be accepted and handed to the host.
#[tokio::test]
async fn crash_probe_send() {
    let scratch = tempfile::tempdir().unwrap();
    let root = std::env::var_os(CHILD_ROOT)
        .map(PathBuf::from)
        .unwrap_or_else(|| scratch.path().to_owned());
    let (store, ledger) = crate::tests::open(&root.join("store.db"));
    let provider = FakeProvider::with_modules(&["aft", "prefrontal-core", "magic-context"]);
    let host = FakeHost::new(ledger.clone(), Some(provider.clone()));
    let clock = Arc::new(AtomicU64::new(1_000_000));
    let runner = runner_on(&store, &ledger, &host, &provider, &clock);
    let body = json!({"method": "session.send", "params": send("crash probe", "probe")});
    let reply: Value = serde_json::from_str(
        &runner
            .dispatch(&owner(), body.to_string().as_bytes())
            .await
            .unwrap(),
    )
    .unwrap();
    // `active` means the host received the prompt and the run started.
    assert_eq!(reply["state"], "active", "{reply}");
}

#[cfg(not(feature = "runner-crash-hooks"))]
#[test]
fn crash_dir_env_has_no_effect_without_the_crash_hook_feature() {
    use cortexkit_role_llm_runner::points::{ADMITTED, SEND_RECORDED};
    for point in [ADMITTED, SEND_RECORDED] {
        let root = armed(point, 0o700);
        expect_probe_passes(spawn_probe(root.path()));
        let crash = root.path().join("crash");
        assert!(!crash.join("reached").exists(), "{point} was acknowledged");
        assert!(
            !crash.join("reached.pending").exists(),
            "{point} was written"
        );
        assert_eq!(std::fs::read_to_string(crash.join("arm")).unwrap(), point);
    }
}

#[cfg(feature = "runner-crash-hooks")]
#[test]
fn an_armed_point_stops_the_runner_right_after_its_durable_write() {
    use cortexkit_role_llm_runner::points::{ADMITTED, SEND_RECORDED};
    use std::os::unix::process::ExitStatusExt;
    use thalamus_harness::contract::DeliveryId;
    for point in [ADMITTED, SEND_RECORDED] {
        let root = armed(point, 0o700);
        let crash = root.path().join("crash");
        let mut child = spawn_probe(root.path());
        let deadline = Instant::now() + WAIT;
        while !crash.join("reached").exists() {
            if Instant::now() > deadline || child.try_wait().unwrap().is_some() {
                let _ = child.kill();
                let output = child.wait_with_output().unwrap();
                panic!(
                    "{point} was never reached: {}",
                    String::from_utf8_lossy(&output.stdout)
                );
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        let ack: Value =
            serde_json::from_slice(&std::fs::read(crash.join("reached")).unwrap()).unwrap();
        let identity = thalamus_harness::process_identity::read_identity(child.id())
            .unwrap()
            .expect("stopped runner child identity");
        assert_eq!(
            ack,
            json!({"point": point, "pid": child.id(), "identity": identity})
        );
        // Stopped, not exited: the rig, not the runner, ends the process.
        assert!(child.try_wait().unwrap().is_none());
        assert!(!crash.join("arm").exists(), "the arm was not consumed");
        child.kill().unwrap();
        assert_eq!(child.wait().unwrap().signal(), Some(9));

        // The cut holds the send and its run, and the host never received the prompt.
        let (store, ledger) = crate::tests::open(&root.path().join("store.db"));
        let sends: Vec<String> = store
            .with_conn(|c| {
                c.prepare("SELECT record FROM harness_runner_send")?
                    .query_map([], |r| r.get(0))?
                    .collect()
            })
            .unwrap();
        let [send] = sends.as_slice() else {
            panic!("{point}: expected one durable send, found {sends:?}");
        };
        let send: SendRecord = serde_json::from_str(send).unwrap();
        let runs: i64 = store
            .with_conn(|c| c.query_row("SELECT count(*) FROM harness_runner_run", [], |r| r.get(0)))
            .unwrap();
        assert_eq!(runs, 1, "{point}");
        assert!(
            ledger
                .lock()
                .unwrap()
                .record(&DeliveryId(send.delivery_id.clone()))
                .unwrap()
                .is_none(),
            "{point}: the prompt reached the host after the cut"
        );
        tokio::runtime::Runtime::new().unwrap().block_on(async {
            let provider = FakeProvider::with_modules(&["aft", "prefrontal-core", "magic-context"]);
            let host = FakeHost::new(ledger.clone(), Some(provider.clone()));
            let clock = Arc::new(AtomicU64::new(1_000_001));
            let runner = runner_on(&store, &ledger, &host, &provider, &clock);
            runner.recover().await.unwrap();
            host.answer(&host.only(), "resumed after SIGKILL", None);
            // A finished host message arrives through the plugin batch path;
            // observation no longer polls the host's message list.
            use crate::bridge::shim_v4::{Batch, Message, WindowIngest};
            let reference = owner().session_ref().unwrap();
            let record = runner.session(&reference).unwrap().unwrap();
            let message: Value =
                host.session(|session| serde_json::from_str(session.rows.last().unwrap()).unwrap());
            runner
                .batch(
                    &reference,
                    Batch {
                        lineage: record.lineage,
                        base: None,
                        messages: vec![Message {
                            mid: message["info"]["id"].as_str().unwrap().to_owned(),
                            digest: store::transcript::digest(&message),
                            message,
                            live: false,
                            point_read: true,
                            tags: vec![],
                            tag_rendered: None,
                        }],
                        steps: vec![],
                        refusal: None,
                        resync: None,
                    },
                )
                .await
                .unwrap();
            runner.observe(&owner().session_ref().unwrap()).await;
            let run: RunRecord = runner
                .store
                .read(&owner().session_ref().unwrap(), |tx| tx.run(&send.run_id))
                .unwrap()
                .unwrap();
            assert_eq!(run.state, "completed", "{point}");
            assert_eq!(
                host.session(|s| s.rows.len()),
                2,
                "the send was replayed twice"
            );
        });
    }
}

#[cfg(feature = "runner-crash-hooks")]
#[test]
fn unreached_or_unsafely_armed_points_leave_the_runner_running() {
    use cortexkit_role_llm_runner::points::{RETENTION_TOMBSTONED, SEND_RECORDED};
    // A point the send never reaches, and a reachable point armed in a directory that
    // is not owner-only.
    for (point, mode) in [(RETENTION_TOMBSTONED, 0o700), (SEND_RECORDED, 0o770)] {
        let root = armed(point, mode);
        expect_probe_passes(spawn_probe(root.path()));
        assert!(!root.path().join("crash/reached").exists(), "{point}");
    }
}
