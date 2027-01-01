//! A prompt the shared server was handed and had not run when it stopped waits in the
//! session's inbox, which the next server opens too. The next module instance reaches the
//! new server before it ends the old server's runs, withdraws each such prompt there, and
//! hands it over again itself: it runs once, in order, as its own send's run. A steer parked
//! for a turn the stop cut goes into that turn's run when the run resumes. A prompt the old
//! server stored is left alone, and a restart that keeps the server changes nothing.
use super::*;
use crate::runner::{host::AdmissionPause, send::ACCEPTED_OBSERVATION_PAUSES};

/// The text of the newest user message `request` carried, as the model saw it.
fn newest_user(request: &Value) -> String {
    request["body"]["messages"]
        .as_array()
        .and_then(|messages| {
            messages
                .iter()
                .rev()
                .find(|message| message["role"] == "user")
        })
        .map(|message| message["content"].to_string())
        .unwrap_or_default()
}

/// The index of each model request since `from` whose newest user message says `text`.
fn asked(rig: &Rig, from: usize, text: &str) -> Vec<usize> {
    rig.captures()
        .iter()
        .enumerate()
        .skip(from)
        .filter(|(_, request)| newest_user(request).contains(text))
        .map(|(index, _)| index)
        .collect()
}

/// The texts waiting in session `native`'s inbox.
fn inbox(rig: &Rig, native: &str) -> Vec<String> {
    server_api(rig, "GET", &format!("/api/session/{native}/inbox"), None)["data"]
        .as_array()
        .cloned()
        .unwrap_or_default()
        .iter()
        .map(|item| {
            item["payload"]["text"]
                .as_str()
                .unwrap_or_default()
                .to_owned()
        })
        .collect()
}

async fn wait_for_inbox(rig: &Rig, native: &str, text: &str) {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
    while !inbox(rig, native).iter().any(|waiting| waiting == text) {
        assert!(
            std::time::Instant::now() < deadline,
            "{text:?} never waited in the inbox: {:?}",
            inbox(rig, native)
        );
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
}

/// Run `run_id`'s status once it has ended, waiting up to two minutes.
async fn ended(rig: &Rig, binding: &super::super::Binding, run_id: &Value) -> Value {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(120);
    loop {
        let status = rig
            .call(binding, "run.status", json!({"run_id": run_id}))
            .await;
        if !matches!(
            status["state"].as_str(),
            Some("pending" | "active" | "paused")
        ) {
            return status;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "the run never ended: {status}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
}

fn runs(rig: &Rig, binding: &super::super::Binding) -> i64 {
    let reference = binding.session_ref().unwrap();
    rig.store
        .with_read(|conn| {
            conn.query_row(
                "SELECT count(*) FROM harness_runner_run WHERE session_ref=?1",
                [&reference],
                |row| row.get(0),
            )
        })
        .unwrap()
}

fn ending_recorded(rig: &Rig) -> bool {
    crate::opencode2::ending::path(
        &thalamus_holder::holders_dir(&rig.root),
        crate::opencode2::held::HOST_ID,
    )
    .exists()
}

/// Stop the module as a stop that ends the hosts does: the server stops, and then the
/// stop's sweep gives every delivery still in flight an unknown outcome.
async fn stop_ending_hosts(rig: &Rig) {
    rig.running.shutdown().await;
    crate::wire::sweep_in_flight(&rig.ledger, &Default::default()).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs OpenCode 2 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
#[cfg(unix)]
async fn real_opencode2_replaces_a_server_while_an_idle_head_is_frozen() {
    use std::time::Duration;

    let recording = crate::opencode2::retry_observation::start().await;
    let rig = Rig::start("opencode2-frozen-head-replacement").await;
    rig.runner.set_resume_after_restart(false);
    let mut frozen = rig.binding("ses_frozen");
    let stamp = frozen.stamp.as_mut().unwrap();
    stamp.kind = subc_protocol::scope::ScopeKind::Head;
    stamp.owner_authorized = true;
    stamp.attributes.agent_id = Some("frozen-head".into());
    stamp.project_id = Some("frozen-project".into());
    let first = rig
        .turn(
            &frozen,
            json!({"prompt":"Finish before the move", "send_id":"idle",
            "model":model(), "plan":plan(&["prefrontal-core"])}),
        )
        .await;
    assert_eq!(first["state"], "completed", "{first}");
    let frozen_ref = frozen.session_ref().unwrap();
    crate::runner::agent_data::tests::freeze_opencode2_head(&rig.runner, &frozen_ref);
    let frozen_events = rig.runner.event_log(&frozen_ref);

    let running = rig.binding("ses_running");
    let run = started(
        &rig,
        &running,
        json!({"prompt":"SLOW_STREAM before server replacement", "send_id":"running",
            "model":model(), "plan":plan(&["prefrontal-core"])}),
    )
    .await;
    let native = native_of(&rig, &running);
    tokio::time::timeout(Duration::from_secs(30), async {
        while !recording
            .rows(&native)
            .iter()
            .any(|row| row["event"]["type"] == "session.text.delta")
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the running turn never streamed text");
    let pid = rig.running.server_pid().await.unwrap();
    assert!(std::process::Command::new("kill")
        .args(["-KILL", &pid.to_string()])
        .status()
        .unwrap()
        .success());

    tokio::time::timeout(Duration::from_secs(60), async {
        loop {
            if rig.running.reach_server().await
                && rig.running.server_pid().await.is_some_and(|new| new != pid)
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
    })
    .await
    .expect("the replacement server was never handed out");
    assert!(!ending_recorded(&rig));
    let status = rig
        .call(&running, "run.status", json!({"run_id": run}))
        .await;
    assert_eq!(status["state"], "interrupted", "{status}");
    assert_eq!(rig.runner.event_log(&frozen_ref), frozen_events);
    assert_eq!(
        rig.runner.check_move_write(&frozen_ref).unwrap_err().code,
        "session_moving"
    );

    let next = rig
        .turn(
            &running,
            json!({"prompt":"Answer after replacement", "send_id":"next"}),
        )
        .await;
    assert_eq!(next["state"], "completed", "{next}");
    rig.running.shutdown().await;
}

/// A session whose first turn ran, then a prompt the server takes into the inbox without
/// running it: the session is put on an agent the server doesn't have, so OpenCode leaves
/// the prompt there, and the runner's pass that would withdraw it is held. Answers the
/// session's native id, the parked send's reply, and the pause holding that pass.
async fn park_prompt(
    rig: &Rig,
    binding: &super::super::Binding,
    text: &str,
) -> (String, Value, Arc<AdmissionPause>) {
    let first = rig
        .turn(
            binding,
            json!({"prompt": "First.", "send_id": "first", "model": model()}),
        )
        .await;
    assert_eq!(first["state"], "completed", "{first}");
    let native = native_of(rig, binding);
    rig._watcher.abort();
    let switched = server_api(
        rig,
        "POST",
        &format!("/api/session/{native}/agent"),
        Some(&json!({"agent": "unconfigured-test-agent"})),
    );
    assert!(switched.is_null(), "{switched}");
    let pause = Arc::new(AdmissionPause::default());
    ACCEPTED_OBSERVATION_PAUSES
        .lock()
        .unwrap()
        .insert(binding.session_ref().unwrap(), pause.clone());
    // The driver would tell the runner at once that OpenCode knows no such agent, and the
    // run would end before the hand-over reaches the pause.
    let driver_pass = crate::opencode2::driver::own_passes_for_test(&native)
        .lock_owned()
        .await;
    let parked = rig
        .call(
            binding,
            "session.send",
            json!({"prompt": text, "send_id": "parked"}),
        )
        .await;
    assert!(parked["run_id"].is_string(), "{parked}");
    tokio::time::timeout(std::time::Duration::from_secs(60), pause.reached.notified())
        .await
        .expect("the parked prompt was never handed over");
    drop(driver_pass);
    wait_for_inbox(rig, &native, text).await;
    (native, parked, pause)
}

/// After the relaunch: the parked prompt ran once, before the next send's, as its own
/// send's run, and no other run appeared.
async fn ran_once_in_order(
    rig: &Rig,
    binding: &super::super::Binding,
    native: &str,
    parked: &Value,
    from: usize,
) {
    assert_eq!(inbox(rig, native), Vec::<String>::new(), "still parked");
    let after = rig
        .turn(
            binding,
            json!({"prompt": "After the relaunch.", "send_id": "after"}),
        )
        .await;
    assert_eq!(after["state"], "completed", "{after}");
    let parked_run = ended(rig, binding, &parked["run_id"]).await;
    assert_eq!(parked_run["state"], "completed", "{parked_run}");
    let send = rig
        .call(binding, "session.send_status", json!({"send_id": "parked"}))
        .await;
    assert_eq!(send["delivered"]["as"], "turn", "{send}");
    assert_eq!(send["run_id"], parked["run_id"], "{send}");
    let parked_asked = asked(rig, from, "Parked prompt.");
    let after_asked = asked(rig, from, "After the relaunch.");
    assert_eq!(
        parked_asked.len(),
        1,
        "the parked prompt ran {parked_asked:?}"
    );
    assert!(
        parked_asked[0] < after_asked[0],
        "the parked prompt ran after a later one: {parked_asked:?} {after_asked:?}"
    );
    assert_eq!(runs(rig, binding), 3, "a run no send owns appeared");
    assert_eq!(inbox(rig, native), Vec::<String>::new());
    assert!(!ending_recorded(rig));
}

/// A prompt parked in the inbox as the module stop ended the server runs once, after the
/// relaunch, before the next send's, as its own send's run; it is never run twice.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_a_prompt_parked_at_a_server_stop_runs_once_in_order() {
    let mut rig = Rig::start("real-opencode2-parked-prompt").await;
    let binding = rig.binding("ses_parked_prompt");
    let (native, parked, pause) = park_prompt(&rig, &binding, "Parked prompt.").await;
    let from = rig.captures().len();
    stop_ending_hosts(&rig).await;
    rig.restart().await;
    ran_once_in_order(&rig, &binding, &native, &parked, from).await;
    rig.running.shutdown().await;
    // The stopped instance's hand-over task, which a real stop ends with its process.
    pause.go.notify_one();
}

/// The next instance launches the new server and dies before ending the old server's runs.
/// The instance after it adopts that server, finds the old server's ending recorded, and
/// ends those runs through it before anything else reaches it: the parked prompt is
/// withdrawn and runs once, in order, as without the crash, and no second server starts.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_an_instance_dying_before_the_old_runs_end_leaves_them_to_the_next() {
    let mut rig = Rig::start("real-opencode2-parked-crash").await;
    let binding = rig.binding("ses_parked_crash");
    let (native, parked, pause) = park_prompt(&rig, &binding, "Parked prompt.").await;
    let from = rig.captures().len();
    stop_ending_hosts(&rig).await;

    // The next instance reaches a new server, and stops before the old runs end.
    let holders = thalamus_holder::holders_dir(&rig.root);
    crate::opencode2::Opencode2Host::fail_endings_for_test(&holders, true);
    let (dying_runner, dying, dying_watcher) = Rig::open(
        &rig.store,
        &rig.ledger,
        &rig.config,
        &rig.root,
        &rig.provider,
        rig.mc.as_ref(),
        rig.generation,
        None,
        rig.vault.as_ref(),
        &rig.secrets,
    )
    .await;
    assert!(
        dying.host().start_server().await.is_err(),
        "the server was handed out with the old runs open"
    );
    let launched = dying
        .server_pid()
        .await
        .expect("the dying instance reached no server");
    assert!(
        ending_recorded(&rig),
        "the old server's ending isn't recorded"
    );
    // Read from the store: the stopped instance's hand-over task still holds its lock.
    let send: super::super::SendRecord = rig
        .runner
        .store
        .read(&binding.session_ref().unwrap(), |tx| {
            tx.send(&json!(["prefrontal-core", "parked"]).to_string())
        })
        .unwrap()
        .unwrap();
    assert!(
        send.delivered.is_none(),
        "settled before its ending: {:?}",
        send.delivered
    );
    dying.host().release().await;
    dying_watcher.abort();
    drop((dying_runner, dying));
    crate::opencode2::Opencode2Host::fail_endings_for_test(&holders, false);

    // The instance after it adopts that server and ends the old runs through it.
    rig.generation += 1;
    let (runner, running, watcher) = Rig::open(
        &rig.store,
        &rig.ledger,
        &rig.config,
        &rig.root,
        &rig.provider,
        rig.mc.as_ref(),
        rig.generation,
        None,
        rig.vault.as_ref(),
        &rig.secrets,
    )
    .await;
    running.host().start_server().await.unwrap();
    runner.background_recovery().await;
    rig.runner = runner;
    rig.running = running;
    rig._watcher = watcher;
    assert_eq!(
        rig.running.server_pid().await,
        Some(launched),
        "a second server started"
    );
    ran_once_in_order(&rig, &binding, &native, &parked, from).await;
    rig.running.shutdown().await;
    pause.go.notify_one();
}

/// A steer parked for a turn the server's stop cut runs once, in that turn's run: the run
/// was cut with no tool call in flight, so it keeps its run id and takes its cut step again
/// after the relaunch (ARCHITECTURE.md, Lifecycle, Stop), and the steer goes in at a step.
/// The turn's own prompt, which the server had stored, is left alone: it isn't withdrawn or
/// handed over again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_a_steer_parked_at_a_server_stop_joins_the_resumed_run() {
    let mut rig = Rig::start("real-opencode2-parked-steer").await;
    let binding = rig.binding("ses_parked_steer");
    let first = rig
        .turn(
            &binding,
            json!({"prompt": "First.", "send_id": "first", "model": model()}),
        )
        .await;
    assert_eq!(first["state"], "completed", "{first}");
    let native = native_of(&rig, &binding);
    let from = rig.captures().len();
    // A turn whose model step takes thirty seconds, so the steer waits for its next step.
    let stalled = rig
        .call(
            &binding,
            "session.send",
            json!({"prompt": "STALL_TURN Long turn.", "send_id": "stalled"}),
        )
        .await;
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
    while asked(&rig, from, "STALL_TURN Long turn.").is_empty() {
        assert!(
            std::time::Instant::now() < deadline,
            "the stalled step never began"
        );
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    let steer = rig
        .call(
            &binding,
            "session.send",
            json!({"prompt": "Parked steer.", "send_id": "steer", "delivery": "steer"}),
        )
        .await;
    assert_eq!(steer["run_id"], stalled["run_id"], "{steer}");
    wait_for_inbox(&rig, &native, "Parked steer.").await;
    stop_ending_hosts(&rig).await;
    rig.restart().await;
    assert_eq!(inbox(&rig, &native), Vec::<String>::new(), "still parked");
    let after = rig
        .turn(
            &binding,
            json!({"prompt": "After the relaunch.", "send_id": "after"}),
        )
        .await;
    assert_eq!(after["state"], "completed", "{after}");

    let stalled_run = ended(&rig, &binding, &stalled["run_id"]).await;
    assert_resumed(
        &rig,
        &binding,
        &stalled["run_id"],
        &stalled_run,
        "STALL_TURN Long turn.",
    );
    let steer_send = rig
        .call(&binding, "session.send_status", json!({"send_id": "steer"}))
        .await;
    // The stalled run kept its run id across the stop and took its cut step again, so the
    // steer parked for it went into that run at a step, not into a run of its own.
    assert_eq!(steer_send["delivered"]["as"], "step", "{steer_send}");
    assert_eq!(steer_send["run_id"], stalled["run_id"], "{steer_send}");
    let stalled_send = rig
        .call(
            &binding,
            "session.send_status",
            json!({"send_id": "stalled"}),
        )
        .await;
    assert_eq!(stalled_send["run_id"], stalled["run_id"], "{stalled_send}");

    let steer_asked = asked(&rig, from, "Parked steer.");
    let after_asked = asked(&rig, from, "After the relaunch.");
    assert_eq!(steer_asked.len(), 1, "the steer ran {steer_asked:?}");
    assert!(
        steer_asked[0] < after_asked[0],
        "{steer_asked:?} {after_asked:?}"
    );
    // The resumed step asks for the stored prompt again from the stored history; the server
    // must still hold that prompt once, not a copy handed over again.
    let stored_prompts = server_api(
        &rig,
        "GET",
        &format!("/api/session/{native}/message?order=asc&limit=200"),
        None,
    )["data"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|row| row["type"] == "user" && row.to_string().contains("STALL_TURN Long turn."))
        .count();
    assert_eq!(stored_prompts, 1, "the stored prompt was handed over again");
    // The steer never went in with a tool result: no request carried a tool message.
    assert!(rig
        .captures()
        .iter()
        .skip(from)
        .all(|request| !request.to_string().contains("\"role\":\"tool\"")));
    // The first turn, the stalled run (with the steer) and the turn after the relaunch.
    assert_eq!(runs(&rig, &binding), 3, "a run no send owns appeared");
    rig.running.shutdown().await;
}

/// A restart that keeps the server leaves a steer parked in the inbox to the server, which
/// takes it into the running turn at its next step: the steer is not withdrawn, and no ending
/// is recorded for the server's runs.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_a_restart_keeping_the_server_leaves_a_parked_steer_to_it() {
    let mut rig = Rig::start("real-opencode2-parked-kept").await;
    let binding = rig.binding("ses_parked_kept");
    let first = rig
        .turn(
            &binding,
            json!({"prompt": "First.", "send_id": "first", "model": model()}),
        )
        .await;
    assert_eq!(first["state"], "completed", "{first}");
    let native = native_of(&rig, &binding);
    let from = rig.captures().len();
    let stalled = rig
        .call(
            &binding,
            "session.send",
            json!({"prompt": "STALL_TURN Long turn.", "send_id": "stalled"}),
        )
        .await;
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
    while asked(&rig, from, "STALL_TURN Long turn.").is_empty() {
        assert!(
            std::time::Instant::now() < deadline,
            "the stalled step never began"
        );
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    let steer = rig
        .call(
            &binding,
            "session.send",
            json!({"prompt": "Kept steer.", "send_id": "steer", "delivery": "steer"}),
        )
        .await;
    assert_eq!(steer["run_id"], stalled["run_id"], "{steer}");
    wait_for_inbox(&rig, &native, "Kept steer.").await;
    let pid = rig.running.server_pid().await;
    rig.restart_keeping_hosts(None).await.unwrap();
    assert_eq!(
        rig.running.server_pid().await,
        pid,
        "the server was replaced"
    );
    assert!(!ending_recorded(&rig));
    let run = ended(&rig, &binding, &stalled["run_id"]).await;
    assert_eq!(run["state"], "completed", "{run}");
    let steer_send = rig
        .call(&binding, "session.send_status", json!({"send_id": "steer"}))
        .await;
    assert_eq!(steer_send["run_id"], stalled["run_id"], "{steer_send}");
    assert_eq!(steer_send["delivered"]["as"], "step", "{steer_send}");
    assert_eq!(inbox(&rig, &native), Vec::<String>::new());
    assert!(
        rig.captures()
            .iter()
            .skip(from)
            .any(|request| request.to_string().contains("Kept steer.")),
        "the server never took the steer in"
    );
    assert_eq!(runs(&rig, &binding), 2, "a run no send owns appeared");
    rig.running.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_the_watcher_retries_an_ending_on_the_attached_replacement() {
    let mut rig = Rig::start("real-opencode2-parked-retry").await;
    let binding = rig.binding("ses_parked_retry");
    let (native, _, pause) = park_prompt(&rig, &binding, "Parked prompt.").await;
    stop_ending_hosts(&rig).await;
    let holders = thalamus_holder::holders_dir(&rig.root);
    crate::opencode2::Opencode2Host::fail_endings_for_test(&holders, true);
    rig.generation += 1;
    let (_runner, running, watcher) = Rig::open_with_watcher(
        &rig.store,
        &rig.ledger,
        &rig.config,
        &rig.root,
        &rig.provider,
        rig.mc.as_ref(),
        rig.generation,
        None,
        rig.vault.as_ref(),
        &rig.secrets,
        false,
        false,
    )
    .await;
    assert!(watcher.is_none(), "only the host watcher should run");
    // The replacement starts beside the module.
    let pid = tokio::time::timeout(std::time::Duration::from_secs(60), async {
        loop {
            if let Some(pid) = running.server_pid().await {
                return pid;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the replacement is attached");
    assert!(
        ending_recorded(&rig),
        "the first ending attempt was not held"
    );
    crate::opencode2::Opencode2Host::fail_endings_for_test(&holders, false);

    // No send, runner watcher, or explicit host reach retries the failed ending.
    let ended = tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while crate::opencode2::server_endpoint(
            &rig.root.join("opencode2-server").to_string_lossy(),
        )
        .is_none()
        {
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    })
    .await;
    let parked = ended.is_ok().then(|| inbox(&rig, &native));
    let after = running.server_pid().await;
    running.shutdown().await;
    pause.go.notify_one();
    assert!(ended.is_ok(), "the host watcher never retried the ending");
    assert_eq!(parked, Some(Vec::new()), "the ending left a parked prompt");
    assert_eq!(after, Some(pid), "the watcher replaced a healthy server");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs OpenCode in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_lands_a_prompt_listed_behind_an_indexed_row() {
    use thalamus_harness::{contract::DeliveryId, ledger::ReceiptState};
    let rig = Rig::start("real-opencode2-late-prompt").await;
    let binding = rig.binding("ses_late_prompt");
    let (native, _, pause) = park_prompt(&rig, &binding, "Late row.").await;
    let reference = binding.session_ref().unwrap();
    let send: super::super::SendRecord = rig
        .runner
        .store
        .snapshot(&reference, |tx| {
            tx.send(&json!(["prefrontal-core", "parked"]).to_string())
        })
        .unwrap()
        .unwrap();
    let delivery = DeliveryId(send.delivery_id);
    let receipt = rig
        .ledger
        .lock()
        .unwrap()
        .record(&delivery)
        .unwrap()
        .unwrap();
    let mid = receipt.host_metadata.unwrap().message_id.0;
    let newer = rig.runner.newest_stored_mid(&reference).unwrap().unwrap();
    server_api(
        &rig,
        "DELETE",
        &format!("/api/session/{native}/inbox/{mid}"),
        None,
    );
    {
        // Publish the delayed row below the already indexed tip, without a model turn.
        let db = server_store(&rig);
        let (seq, time, raw): (i64, i64, String) = db.query_row(
            "SELECT seq, time_created, data FROM session_message WHERE session_id=?1 AND type='user' ORDER BY seq LIMIT 1",
            [&native], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        ).unwrap();
        let mut row: Value = serde_json::from_str(&raw).unwrap();
        row["text"] = json!("Late row.");
        row["metadata"] = json!({crate::runner::store::entry_codec::opencode2::DELIVERY_KEY: {"mode":"idle_start", "delivery_id": delivery.0}});
        db.execute(
            "INSERT INTO session_message(id, session_id, type, seq, time_created, time_updated, data) VALUES(?1,?2,'user',?3,?4,?4,?5)",
            rusqlite::params![mid, native, seq - 1, time - 1, row.to_string()],
        ).unwrap();
    }
    let listed = server_api(
        &rig,
        "GET",
        &format!("/api/session/{native}/message?order=desc&limit=20"),
        None,
    );
    let ids: Vec<&str> = listed["data"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|row| row["id"].as_str())
        .collect();
    assert!(
        ids.iter().position(|id| *id == newer).unwrap()
            < ids.iter().position(|id| *id == mid).unwrap(),
        "the delayed row must list behind the indexed tip: {ids:?}"
    );
    pause.go.notify_one();
    rig.running.host().test_rewrote(&native, &mid);
    rig.running.host().bring_in(&native).await.unwrap();
    let stored = rig.runner.message_stored(&reference, &mid).unwrap();
    let history = rig
        .call(&binding, "session.history", json!({"limit": 50}))
        .await;
    let receipt = rig
        .ledger
        .lock()
        .unwrap()
        .record(&delivery)
        .unwrap()
        .unwrap();
    rig.running.shutdown().await;
    assert!(stored, "the delayed prompt never reached runner history");
    assert!(
        history["messages"]
            .as_array()
            .is_some_and(
                |messages| messages.iter().any(|message| message["mid"] == mid
                    && message["message"].to_string().contains("Late row."))
            ),
        "the delayed prompt's body was not served: {history}"
    );
    assert!(
        matches!(receipt.state, ReceiptState::Landed { .. }),
        "the delayed prompt's receipt did not land: {receipt:?}"
    );
}
