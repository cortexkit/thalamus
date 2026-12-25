//! A killed server's partial reply must not block a session's later messages.
use super::*;
use crate::sqlite_integer::read_u64;

mod call_on_its_way;
mod cut_tool_stream;
mod omitted_parts;
mod unwoken;

fn rows(rig: &Rig, native: &str) -> Vec<Value> {
    server_api(
        rig,
        "GET",
        &format!("/api/session/{native}/message?order=asc&limit=100"),
        None,
    )["data"]
        .as_array()
        .unwrap()
        .clone()
}

fn assert_unsettled(rig: &Rig, reference: &str, mid: &str) {
    rig.runner
        .store
        .snapshot(reference, |tx| {
            assert!(
                !tx.owes_output_refs_for(mid)?,
                "an abandoned reply must not owe finished-reply work"
            );
            assert!(
                tx.output_ref_descriptors(mid)?.is_empty(),
                "an abandoned reply must not have a finished-reply reference set"
            );
            Ok(())
        })
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
#[cfg(unix)]
async fn real_opencode2_resumes_a_cut_step_under_the_same_run() {
    let recording = crate::opencode2::retry_observation::start().await;
    let rig = Rig::start("opencode2-resume-cut").await;
    rig.runner.set_resume_after_restart(true);
    let binding = rig.binding("ses_resume_cut");
    let reference = binding.session_ref().unwrap();
    let run = started(
        &rig,
        &binding,
        json!({
            "prompt": "SLOW_STREAM resume this exact step", "send_id": "resume-step",
            "model": model(), "plan": plan(&["prefrontal-core"])
        }),
    )
    .await;
    let native = native_of(&rig, &binding);
    tokio::time::timeout(std::time::Duration::from_secs(30), async {
        while !recording
            .rows(&native)
            .iter()
            .any(|row| row["event"]["type"] == "session.text.delta")
        {
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the cut attempt never streamed text");
    let partial = rows(&rig, &native)
        .into_iter()
        .find(|row| row["type"] == "assistant" && !row["time"]["completed"].is_number())
        .expect("the cut attempt has no native message");
    let partial = partial["id"].as_str().unwrap();
    let pid = rig.running.server_pid().await.unwrap();
    assert!(std::process::Command::new("kill")
        .args(["-KILL", &pid.to_string()])
        .status()
        .unwrap()
        .success());
    new_server(&rig, pid).await;
    let status = settle(&rig.runner, &binding, &run, 60).await;
    let requests: Vec<_> = rig
        .captures()
        .into_iter()
        .filter_map(|row| row["raw_body"].as_str().map(str::to_owned))
        .collect();
    assert_eq!(
        requests.len(),
        2,
        "cut-step request bytes: {requests:?}; status: {status}"
    );
    assert_eq!(requests[0], requests[1]);
    assert_eq!(status["state"], "completed", "{status}");
    assert!(!rig.runner.message_stored(&reference, partial).unwrap());
    let endings: Vec<_> = rig
        .runner
        .event_log(&reference)
        .into_iter()
        .filter(|e| e["event"] == "run_ended")
        .collect();
    assert_eq!(endings.len(), 1, "{endings:?}");
    assert_eq!(endings[0]["run_id"], run);
    rig.running.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_takes_a_killed_servers_abandoned_reply_before_the_next_prompt() {
    let recording = crate::opencode2::retry_observation::start().await;
    let rig = Rig::start("real-opencode2-abandoned-reply").await;
    let binding = rig.binding("ses_abandonedreply");
    let reference = binding.session_ref().unwrap();
    let run = started(
        &rig,
        &binding,
        json!({
            "prompt": "SLOW_STREAM before the server dies.", "send_id": "stream",
            "model": model(), "plan": plan(&["prefrontal-core"])
        }),
    )
    .await;
    let native = native_of(&rig, &binding);
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(60);
    let mid =
        loop {
            // Streaming text is published before OpenCode flushes its content into the row.
            if recording.rows(&native).iter().any(|row| {
                row["kind"] == "host_event" && row["event"]["type"] == "session.text.delta"
            }) {
                let reply = rows(&rig, &native)
                    .into_iter()
                    .find(|row| row["type"] == "assistant" && !row["time"]["completed"].is_number())
                    .expect("streamed output has no unfinished reply");
                break reply["id"].as_str().unwrap().to_owned();
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "the model never streamed a partial reply"
            );
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        };
    rig.running.driver().bring_in(&native).await.unwrap();
    assert!(
        !rig.runner.message_stored(&reference, &mid).unwrap(),
        "the current server's reply must wait"
    );
    let pid = rig.running.server_pid().await.unwrap();
    assert!(std::process::Command::new("kill")
        .args(["-KILL", &pid.to_string()])
        .status()
        .unwrap()
        .success());
    new_server(&rig, pid).await;
    let abandoned = rows(&rig, &native)
        .into_iter()
        .find(|row| row["id"] == mid)
        .unwrap();
    assert!(
        !abandoned["time"]["completed"].is_number(),
        "the new server completed the old reply: {abandoned}"
    );
    assert!(
        abandoned["finish"].is_null() && abandoned["error"].is_null(),
        "not an abandoned streaming reply: {abandoned}"
    );

    // No tool call was in flight, so the run keeps its run id and the new server takes the
    // cut step again from the stored history, leaving the half-written reply out
    // (ARCHITECTURE.md, Lifecycle, Stop): the module never indexes that reply.
    let status = settle(&rig.runner, &binding, &run, 60).await;
    assert_resumed(
        &rig,
        &binding,
        &run,
        &status,
        "SLOW_STREAM before the server dies.",
    );
    rig.running.driver().bring_in(&native).await.unwrap();
    assert!(
        !rig.runner.message_stored(&reference, &mid).unwrap(),
        "the killed server's abandoned reply was indexed"
    );
    assert_unsettled(&rig, &reference, &mid);
    let before = rig.captures().len();
    let status = rig
        .turn(
            &binding,
            json!({"prompt": "Answer after the server replacement.", "send_id": "later"}),
        )
        .await;
    assert_eq!(
        status["state"], "completed",
        "the later prompt was not answered: {status}"
    );
    assert!(
        rig.captures().len() > before,
        "the later prompt never reached the model"
    );
    let later = rows(&rig, &native);
    let prompt = later
        .iter()
        .find(|row| row["type"] == "user" && row["text"] == "Answer after the server replacement.")
        .unwrap();
    assert!(rig
        .runner
        .message_stored(&reference, prompt["id"].as_str().unwrap())
        .unwrap());
    // The stand-in streams forty words when SLOW_STREAM occurs anywhere in the history.
    assert!(
        later
            .iter()
            .filter(|row| row["type"] == "assistant" && row["time"]["completed"].is_number())
            .any(|row| row["id"] != mid
                && row["content"].to_string().contains("word39")
                && rig
                    .runner
                    .message_stored(&reference, row["id"].as_str().unwrap())
                    .unwrap()),
        "the later streamed answer was not indexed: {later:?}"
    );
    // The abandoned reply stays out of the index whatever the server later makes of it:
    // the run that wrote it took its step again without it.
    for _ in 0..3 {
        rig.running.driver().bring_in(&native).await.unwrap();
        assert!(
            !rig.runner.message_stored(&reference, &mid).unwrap(),
            "the abandoned reply was indexed after the later turn"
        );
    }
    let count = rig
        .store
        .with_read(|conn| {
            conn.query_row(
                "SELECT COUNT(*) FROM harness_runner_entry WHERE session_ref=?1 AND mid=?2",
                rusqlite::params![reference, mid],
                |row| read_u64(row, 0),
            )
        })
        .unwrap();
    assert_eq!(count, 0, "the abandoned reply must never be stored");
    rig.running.shutdown().await;
}

/// A reply the server was writing when it stopped, cut while its `bash` call ran, as the
/// module stored it once a new server ran.
struct CutCall {
    native: String,
    reference: String,
    mid: String,
    /// The digest the reply was stored under: that of its body with the call running.
    digest: String,
}

/// Whether `row` holds a tool call still running.
fn runs_a_call(row: &Value) -> bool {
    row["content"]
        .as_array()
        .into_iter()
        .flatten()
        .any(|item| item["type"] == "tool" && item["state"]["status"] == "running")
}

/// Start a turn whose `bash` call the tool provider holds, kill the server while the call
/// runs, and let the module take the session in from the new server: the reply is stored
/// unfinished, its call still running, as the killed server left it. The kill waits until
/// the module holds the call too: OpenCode shows the call running before its `execute`
/// reaches the module, and a server killed in that gap cut a step with no call in flight,
/// which resumes instead (`real_opencode2_a_call_on_its_way_in_at_a_kill_never_runs`).
async fn cut_mid_call(rig: &Rig, binding: &super::super::Binding) -> CutCall {
    use crate::runner::store::tool_call_records::CallState;
    let reference = binding.session_ref().unwrap();
    // Only a tool answering in `tool-result/v1` can hold a call.
    rig.provider
        .result_formats
        .lock()
        .unwrap()
        .insert(("aft".into(), "bash".into()), "tool-result/v1".into());
    rig.provider.tool_replies.lock().unwrap().insert(
        ("aft".into(), "bash".into()),
        json!({"content": [{"type": "text", "text": "Waiting."}], "held": {"reason": "awaiting_consent"}}),
    );
    // Read through a compaction provider, as Magic Context reads a session: every body
    // it reads is checked against its digest.
    let mut managed = plan(&["aft", "prefrontal-core"]);
    managed["compaction_item"] = json!({"provider": "magic-context", "preset": "head"});
    let run = started(
        rig,
        binding,
        json!({
            "prompt": "TOOL_TURN held while the server stops.", "send_id": "held",
            "model": model(), "plan": managed
        }),
    )
    .await;
    let native = native_of(rig, binding);
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(60);
    let mid = loop {
        let held = rig
            .runner
            .open_tool_calls_of(&reference)
            .unwrap()
            .iter()
            .any(|record| record.state == CallState::Held);
        if let Some(reply) = rows(rig, &native)
            .into_iter()
            .find(runs_a_call)
            .filter(|_| held)
        {
            break reply["id"].as_str().unwrap().to_owned();
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the model's call never ran: {:?}",
            rows(rig, &native)
        );
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    };
    let pid = rig.running.server_pid().await.unwrap();
    assert!(std::process::Command::new("kill")
        .args(["-KILL", &pid.to_string()])
        .status()
        .unwrap()
        .success());
    new_server(rig, pid).await;
    let left = rows(rig, &native)
        .into_iter()
        .find(|row| row["id"] == mid)
        .unwrap();
    assert!(
        runs_a_call(&left) && !left["time"]["completed"].is_number(),
        "the new server changed the cut reply before any turn: {left}"
    );
    rig.running.driver().bring_in(&native).await.unwrap();
    assert!(
        rig.runner.message_stored(&reference, &mid).unwrap(),
        "the cut reply was not stored as the killed server left it"
    );
    let lineage = rig.runner.session(&reference).unwrap().unwrap().lineage;
    let digest = rig
        .runner
        .store
        .snapshot(&reference, |tx| tx.entry_index_by_mid(&lineage, &mid))
        .unwrap()
        .unwrap()
        .entry_digest;
    let status = settle(&rig.runner, binding, &run, 60).await;
    assert_ne!(status["state"], "completed", "{status}");
    CutCall {
        native,
        reference,
        mid,
        digest,
    }
}

fn history_version(rig: &Rig, reference: &str) -> u64 {
    rig.store
        .with_read(|conn| {
            conn.query_row(
                "SELECT json_extract(record,'$.history_version') FROM harness_runner_session WHERE session_ref=?1",
                [reference],
                |row| read_u64(row, 0),
            )
        })
        .unwrap()
}

/// The stored entry of `cut`'s reply, its body read back from the server and checked
/// against its digest as every read does.
fn read_back(rig: &Rig, cut: &CutCall) -> Result<(String, Value), crate::Error> {
    let lineage = rig.runner.session(&cut.reference).unwrap().unwrap().lineage;
    let entry = rig
        .runner
        .store
        .snapshot(&cut.reference, |tx| tx.entry_by_mid(&lineage, &cut.mid))?
        .unwrap();
    Ok((
        entry.entry_digest,
        serde_json::from_str(&entry.raw).unwrap(),
    ))
}

/// OpenCode interrupted the cut reply's call, which changed its row (OpenCode 2.3.0 may
/// also mark the reply finished then), and the module took the reply in again as the
/// server holds it now, in a rewrite of the session's history made after `version`.
fn assert_taken_in_again(rig: &Rig, cut: &CutCall, version: u64) {
    let now = rows(rig, &cut.native)
        .into_iter()
        .find(|row| row["id"] == cut.mid)
        .unwrap();
    assert!(
        !runs_a_call(&now),
        "OpenCode did not interrupt the cut reply's call: {now}"
    );
    let (digest, body) = read_back(rig, cut).expect("the cut reply is not readable");
    assert_ne!(digest, cut.digest, "the reply kept its earlier digest");
    assert_eq!(body, now, "the reply is not served as the server holds it");
    assert!(
        history_version(rig, &cut.reference) > version,
        "taking the reply in again did not raise the history version"
    );
}

/// The live case: a pass stored the cut reply before the new server interrupted its call.
/// The module takes the changed reply in again, so a read of it (Magic Context reads each
/// turn's history this way) serves it instead of refusing it as changed, and the next turn
/// runs.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_takes_in_again_a_cut_reply_whose_call_the_next_turn_interrupted() {
    let rig = Rig::start_with("real-opencode2-cut-call", Some(Arc::default())).await;
    let binding = rig.binding("ses_cutcall");
    let cut = cut_mid_call(&rig, &binding).await;
    let version = history_version(&rig, &cut.reference);
    let anchor = rows(&rig, &cut.native)
        .into_iter()
        .find(|row| row["type"] == "user")
        .unwrap()["id"]
        .as_str()
        .unwrap()
        .to_owned();
    let host = rig.running.host();
    let window = host
        .finished_messages_after(&cut.native, Some(&anchor))
        .await
        .unwrap()
        .unwrap();
    assert!(window
        .iter()
        .any(|row| row["id"] == cut.mid && runs_a_call(row)));
    let status = rig
        .turn(
            &binding,
            json!({"prompt": "Answer after the server replacement.", "send_id": "later"}),
        )
        .await;
    assert_eq!(
        status["state"], "completed",
        "the turn after the server replacement did not run: {status}"
    );
    assert_taken_in_again(&rig, &cut, version);
    let window = host
        .finished_messages_after(&cut.native, Some(&anchor))
        .await
        .unwrap()
        .unwrap();
    let (_, settled) = read_back(&rig, &cut).unwrap();
    assert_eq!(
        &**window.iter().find(|row| row["id"] == cut.mid).unwrap(),
        &settled,
        "the kept window still serves the reply from before the driver took it in again"
    );
    rig.running.shutdown().await;
}

/// The stuck case: a build without the check left the cut reply pinned to its body from
/// before OpenCode interrupted its call, so every read of it is refused (which failed each
/// turn of a session Magic Context reads). The next module start takes the reply in again,
/// and the next turn runs.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_a_start_repairs_a_cut_reply_pinned_to_its_earlier_body() {
    let mut rig = Rig::start_with("real-opencode2-cut-call-start", Some(Arc::default())).await;
    let binding = rig.binding("ses_cutcallstart");
    let cut = cut_mid_call(&rig, &binding).await;
    rig.running
        .driver()
        .skip_reply_checks
        .store(true, std::sync::atomic::Ordering::Relaxed);
    // OpenCode interrupts the cut reply's call before the model answers. Stall that
    // answer so no newer reply can replace the cut one as the newest stored reply.
    let stuck = started(
        &rig,
        &binding,
        json!({"prompt": "STALL_TURN after the server replacement.", "send_id": "stuck"}),
    )
    .await;
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(30);
    while rows(&rig, &cut.native)
        .iter()
        .any(|row| row["id"] == cut.mid && runs_a_call(row))
    {
        assert!(
            tokio::time::Instant::now() < deadline,
            "OpenCode never interrupted the cut reply's call"
        );
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    // Every read of the reply is now refused: the state a build without the check leaves
    // a session in.
    read_back(&rig, &cut).expect_err("the pinned reply was read");
    // The stalled turn's step either reached the model before the reply was pinned, or
    // was refused for the unreadable transcript, which ends its run in error. Which one
    // is left to OpenCode's timing; wait until it is one or the other.
    let stall = "STALL_TURN after the server replacement.";
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(30);
    let stalled = loop {
        if rig
            .captures()
            .iter()
            .any(|capture| capture["body"].to_string().contains(stall))
        {
            break true;
        }
        if stored_run(&rig, &binding, &stuck).terminal() {
            break false;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the stalled turn neither reached the model nor ended"
        );
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    };
    assert_eq!(
        rig.runner
            .newest_reply(&cut.reference)
            .unwrap()
            .map(|reply| reply.mid),
        Some(cut.mid.clone()),
        "the pinned reply is not the newest the module stores"
    );
    let version = history_version(&rig, &cut.reference);
    // Reproduce a startup where the holder's catch-up sees no attached sessions.
    // No subsequent event should be needed to make the pinned reply readable again.
    rig.restart_with_catch_up_first(true).await;
    // The start's first pass over the session takes the pinned reply in again, in a rewrite
    // that raises the history version, and reads serve it.
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(30);
    loop {
        if history_version(&rig, &cut.reference) > version {
            if let Ok((digest, _)) = read_back(&rig, &cut) {
                assert_ne!(digest, cut.digest, "the reply kept its earlier digest");
                break;
            }
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the start never took the pinned reply in again"
        );
        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
    }
    rig.running.driver().keep_stream_down(false);
    let status = settle(&rig.runner, &binding, &stuck, 90).await;
    if stalled {
        // The restart ended the server mid-stall with no tool call in flight, so the
        // stalled run keeps its run id and takes its step again (ARCHITECTURE.md,
        // Lifecycle, Stop), stalling once more before the next turn can run.
        assert_resumed(&rig, &binding, &stuck, &status, stall);
    } else {
        assert_eq!(status["state"], "error", "{status}");
        assert_eq!(
            status["error"]["provider_code"], "compaction_unavailable",
            "{status}"
        );
    }
    let status = rig
        .turn(
            &binding,
            json!({"prompt": "Answer after the module started again.", "send_id": "after"}),
        )
        .await;
    assert_eq!(
        status["state"], "completed",
        "the turn after the start did not run: {status}"
    );
    rig.running.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs pinned OpenCode 2 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_cut_call_continues_and_three_cut_steps_end_run() {
    let rig = Rig::start("real-opencode2-length-cut-call").await;
    for cuts in [1, 3] {
        let binding = rig.binding(&format!("ses_lengthcut_calls{cuts}"));
        let prompt = format!("OUTPUT_LIMIT_CALLS:{cuts}");
        let mut send = json!({"prompt":prompt,"send_id":"cut-calls","model":model(),
            "plan":plan(&["aft", "prefrontal-core"])});
        if cuts == 1 {
            send["generation"] = json!({"max_output_tokens":19});
        }
        let run = started(&rig, &binding, send).await;
        let status = settle(&rig.runner, &binding, &run, 30).await;
        if cuts == 1 {
            assert_eq!(status["state"], "completed", "{status}");
            assert_eq!(status["finish"], "stop", "{status}");
        } else {
            assert_eq!(status["state"], "error", "{status}");
            if status["error"]["provider_code"] != "output_limit" {
                let page = rig
                    .call(&binding, "run.tool_calls", json!({"run_id":run}))
                    .await;
                let read = rig.call(&binding, "session.read", json!({})).await;
                panic!("unexpected terminal error: {status}; calls: {page}; transcript: {read}");
            }
            assert_eq!(status["error"]["provider_code"], "output_limit", "{status}");
            assert_eq!(status["error"]["class"], "permanent", "{status}");
        }
        let requests: Vec<_> = rig
            .captures()
            .into_iter()
            .filter(|capture| capture["body"]["messages"].to_string().contains(&prompt))
            .collect();
        assert_eq!(
            requests.len(),
            if cuts == 1 { 2 } else { 3 },
            "{requests:?}"
        );
        let page = rig
            .call(&binding, "run.tool_calls", json!({"run_id":run}))
            .await;
        let calls = page["calls"].as_array().unwrap();
        assert_eq!(calls.len(), cuts, "{page}");
        for (i, call) in calls.iter().enumerate() {
            assert_eq!(call["outcome"], "not_executed", "{call}");
            assert!(call.get("dispatched_to").is_none(), "{call}");
            assert_eq!(
                call["reason"].as_str(),
                (cuts == 1 || i < 2).then_some("arguments_incomplete"),
                "{call}"
            );
        }
    }
    assert!(rig
        .provider
        .requests
        .lock()
        .unwrap()
        .iter()
        .all(|(_, request)| request["name"] != "bash"));
    rig.running.shutdown().await;
}
