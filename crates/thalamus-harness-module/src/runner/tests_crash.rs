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
    spawn_named_probe(root, PROBE)
}

fn spawn_named_probe(root: &Path, probe: &str) -> Child {
    Command::new(std::env::current_exe().unwrap())
        .args(["--exact", probe, "--nocapture", "--test-threads=1"])
        .env(CRASH_DIR, root.join("crash"))
        .env(CHILD_ROOT, root)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap()
}

fn receipt_fixture(root: &Path) -> Fixture {
    let mut f = fixture();
    (f.store, f.ledger) = crate::tests::open(&root.join("store.db"));
    f.host = FakeHost::new(f.ledger.clone(), Some(f.provider.clone()));
    f.runner = runner_on(&f.store, &f.ledger, &f.host, &f.provider, &f.clock);
    f
}

async fn record_steer_step(f: &Fixture, replay: &Value) {
    use crate::bridge::shim_v4::{Batch, Step};
    {
        let host_id = f.host.only();
        let mut sessions = f.host.sessions.lock().unwrap();
        let host = sessions.get_mut(&host_id).unwrap();
        host.rows.append(&mut host.pending_user_rows);
        host.busy = true;
    }
    f.batch(vec![]).await;
    let session_ref = owner().session_ref().unwrap();
    let session = f.runner.session(&session_ref).unwrap().unwrap();
    let mut guard = Some(f.runner.lock(&session_ref).await);
    f.runner
        .batch_locked(
            &session_ref,
            Batch {
                lineage: session.lineage,
                base: None,
                messages: vec![],
                steps: vec![Step {
                    included_through_mid: Some(replay["mid"].as_str().unwrap().into()),
                    steers: vec![replay["proof_id"].as_str().unwrap().into()],
                    ..Default::default()
                }],
                refusal: None,
                resync: None,
            },
            false,
            &mut guard,
        )
        .await
        .unwrap();
}

async fn prepare_steer_gap(f: &Fixture, local_tool: bool) -> Value {
    let first = f
        .call(&owner(), "session.send", send("start", "start"))
        .await
        .unwrap();
    let parent = f
        .host
        .session(|s| serde_json::from_str::<Value>(&s.rows[0]).unwrap()["info"]["id"].clone());
    let parts = if local_tool {
        json!([{"id":"receipt-part", "type":"tool", "callID":"receipt-call", "tool":"read", "state":{"status":"running", "input":{}}}])
    } else {
        json!([{"id":"receipt-part", "type":"text", "text":"before the steer"}])
    };
    let mut step = json!({"info":{"id":"receipt-step", "role":"assistant", "parentID":parent, "time":{"created":5}}, "parts":parts});
    f.host.push_raw(&step.to_string());
    // For the local-tool case, keep the steer in pending_user_rows until
    // record_steer_step moves it into host history. The first observe_locked
    // call then sees the old user as latest, isolating the local-tool condition.
    *f.host.defer_next_user_write.lock().unwrap() = local_tool;
    let params =
        json!({"send_id":"receipt-steer", "prompt":"after the tool", "delivery":["steer"]});
    let queued = f
        .call(&owner(), "session.send", params.clone())
        .await
        .unwrap();
    assert_eq!(queued["state"], "pending");
    let session_ref = owner().session_ref().unwrap();
    let record: SendRecord = f
        .runner
        .store
        .read(&session_ref, |tx| {
            tx.sends::<SendRecord>()
                .map(|sends| sends.into_iter().find(|s| s.delivery == "steer").unwrap())
        })
        .unwrap();
    let mid = f
        .ledger
        .lock()
        .unwrap()
        .record(&thalamus_harness::contract::DeliveryId(
            record.delivery_id.clone(),
        ))
        .unwrap()
        .unwrap()
        .host_metadata
        .unwrap()
        .message_id
        .0;
    step["info"]["time"]["completed"] = json!(6);
    step["info"]["finish"] = json!("stop");
    if local_tool {
        step["parts"][0]["state"]["status"] = json!("completed");
        step["parts"][0]["state"]["output"] = json!("released");
    }
    let host_id = f.host.only();
    {
        let mut sessions = f.host.sessions.lock().unwrap();
        let host = sessions.get_mut(&host_id).unwrap();
        host.rows[1] = step.to_string();
        host.busy = false;
    }
    // Ingest finished messages and observe Idle before record_steer_step sends
    // Step.steers. Sealing unknown here would make that later proof too late.
    f.batch(vec![]).await;
    f.runner.observe(&session_ref).await;
    let rows: Vec<Value> = f.host.session(|s| {
        s.rows
            .iter()
            .chain(&s.pending_user_rows)
            .map(|row| serde_json::from_str(row).unwrap())
            .collect()
    });
    json!({"rows":rows,"mid":mid,"proof_id":record.ordered.unwrap().proof_id,"run_id":first["run_id"],"params":params})
}

async fn probe_steer_receipt(local_tool: bool) {
    let scratch = tempfile::tempdir().unwrap();
    let root = std::env::var_os(CHILD_ROOT)
        .map(PathBuf::from)
        .unwrap_or_else(|| scratch.path().to_owned());
    let f = receipt_fixture(&root);
    let replay = prepare_steer_gap(&f, local_tool).await;
    std::fs::write(root.join("receipt-replay.json"), replay.to_string()).unwrap();
    #[cfg(feature = "runner-crash-hooks")]
    super::super::crash_hook::reached("steer_before_model_step");
    record_steer_step(&f, &replay).await;
    #[cfg(feature = "runner-crash-hooks")]
    super::super::crash_hook::reached("steer_step_committed");
    let reply = f
        .call(&owner(), "send.status", json!({"send_id":"receipt-steer"}))
        .await
        .unwrap();
    assert_eq!(
        reply["delivered"],
        json!({"as":"step", "ref":replay["mid"]})
    );
}

#[tokio::test]
async fn crash_probe_steer_receipt() {
    probe_steer_receipt(true).await;
}

#[tokio::test]
async fn crash_probe_steer_parent() {
    probe_steer_receipt(false).await;
}

#[cfg(feature = "runner-crash-hooks")]
fn assert_steer_receipt_crash(receipt_probe: &str) {
    use std::os::unix::process::ExitStatusExt;
    for point in ["steer_before_model_step", "steer_step_committed"] {
        let root = armed(point, 0o700);
        let mut child = spawn_named_probe(root.path(), receipt_probe);
        let reached = root.path().join("crash/reached");
        let deadline = Instant::now() + WAIT;
        while !reached.exists() {
            if Instant::now() > deadline || child.try_wait().unwrap().is_some() {
                let _ = child.kill();
                let output = child.wait_with_output().unwrap();
                panic!(
                    "{point} was never reached: {}\n{}",
                    String::from_utf8_lossy(&output.stdout),
                    String::from_utf8_lossy(&output.stderr)
                );
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        let ack: Value = serde_json::from_slice(&std::fs::read(reached).unwrap()).unwrap();
        assert_eq!(ack["point"], point);
        assert_eq!(ack["pid"], child.id());
        assert!(child.try_wait().unwrap().is_none());
        child.kill().unwrap();
        assert_eq!(child.wait().unwrap().signal(), Some(9));

        tokio::runtime::Runtime::new().unwrap().block_on(async {
            let replay: Value = serde_json::from_slice(
                &std::fs::read(root.path().join("receipt-replay.json")).unwrap(),
            )
            .unwrap();
            let rows: Vec<Value> = serde_json::from_value(replay["rows"].clone()).unwrap();
            let f = receipt_fixture(root.path());
            let session_ref = owner().session_ref().unwrap();
            let session = f.runner.session(&session_ref).unwrap().unwrap();
            let host = session.host.unwrap();
            f.host.sessions.lock().unwrap().insert(
                host.id.0.clone(),
                FakeSession {
                    native: host.native_id.0,
                    rows: rows.iter().map(Value::to_string).collect(),
                    busy: true,
                    ..Default::default()
                },
            );
            if point == "steer_before_model_step" {
                record_steer_step(&f, &replay).await;
            }
            // The model-input witness and step/ref receipt must be durable together,
            // before observation or a resend can do any additional work.
            let step = f
                .runner
                .store
                .snapshot(
                    &session_ref,
                    |tx| Ok(tx.transport()?.1["last_step"].clone()),
                )
                .unwrap();
            assert_eq!(step["steers"], json!([replay["proof_id"]]));
            let delivered = f
                .call(&owner(), "send.status", json!({"send_id":"receipt-steer"}))
                .await
                .unwrap();
            assert_eq!(
                delivered["delivered"],
                json!({"as":"step","ref":replay["mid"]}),
                "{point}: {delivered}"
            );
            assert_eq!(delivered["run_id"], replay["run_id"]);
            f.host.answer(&host.id.0, "after the steer", None);
            f.observe(&session_ref).await;
            let status = f
                .call(&owner(), "send.status", json!({"send_id":"receipt-steer"}))
                .await
                .unwrap();
            assert_eq!(status["state"], "finished");
            assert_eq!(status["delivered"], delivered["delivered"]);
            assert_eq!(status["run_id"], replay["run_id"]);
            assert_eq!(
                f.call(&owner(), "session.send", replay["params"].clone())
                    .await
                    .unwrap(),
                status
            );
            assert!(
                f.runner
                    .store
                    .snapshot(&session_ref, |tx| tx
                        .message_assignment(replay["mid"].as_str().unwrap()))
                    .unwrap()
                    .is_some(),
                "a step receipt must name a stored row"
            );
        });
    }
}

#[cfg(feature = "runner-crash-hooks")]
#[test]
fn steer_receipt_survives_sigkill_between_tool_completion_and_model_step() {
    assert_steer_receipt_crash("runner::tests::crash_points::crash_probe_steer_receipt");
}

#[cfg(feature = "runner-crash-hooks")]
#[test]
fn steer_receipt_survives_sigkill_with_a_newer_user_than_the_last_answer() {
    assert_steer_receipt_crash("runner::tests::crash_points::crash_probe_steer_parent");
}

#[tokio::test]
async fn an_abandoned_tool_or_newer_user_continuation_ends_at_the_idle_backstop() {
    for local_tool in [false, true] {
        let f = fixture();
        let replay = prepare_steer_gap(&f, local_tool).await;
        let run_id = replay["run_id"].as_str().unwrap();
        let session_ref = owner().session_ref().unwrap();
        let state = || {
            f.runner
                .store
                .read(&session_ref, |tx| tx.run::<RunRecord>(run_id))
                .unwrap()
                .unwrap()
        };
        assert_eq!(state().state, "active");
        f.clock.fetch_add(299_999, Ordering::SeqCst);
        f.runner.sweep().await;
        assert_eq!(state().state, "active");
        f.clock.fetch_add(2, Ordering::SeqCst);
        f.runner.sweep().await;
        let ended = state();
        assert_eq!(ended.state, "interrupted");
        assert_eq!(
            ended.end_detail,
            Some(json!({"cause":"idle_backstop","stall_ms":300_001}))
        );
        assert!(f.runner.session(&session_ref).unwrap().unwrap().parked);
        let status = f
            .call(&owner(), "send.status", json!({"send_id":"receipt-steer"}))
            .await
            .unwrap();
        assert_eq!(status["state"], "finished");
        assert_eq!(status["delivered"], json!({"as":"unknown"}));
    }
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
            .expect("the stopped child still has a process identity");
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
                            model_digest: None,
                            edit: None,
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
