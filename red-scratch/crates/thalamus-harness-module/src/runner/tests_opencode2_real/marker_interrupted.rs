//! A compaction interrupted with its server is refused under its old id after a restart.
use super::*;
use std::time::Duration;

fn rows(rig: &Rig, native: &str) -> Vec<Value> {
    server_api(
        rig,
        "GET",
        &format!("/api/session/{native}/message?order=asc&limit=200"),
        None,
    )["data"]
        .as_array()
        .unwrap()
        .clone()
}

/// Stop the server as soon as its own store records a running compaction. A graceful
/// termination lets OpenCode record the interrupted hook before it exits, as at a reboot.
/// This watches what OpenCode records and never writes its store.
fn stop_at_running_compaction(
    rig: &Rig,
    native: &str,
    pid: u32,
) -> (
    std::thread::JoinHandle<()>,
    tokio::sync::oneshot::Receiver<Result<String, String>>,
) {
    use rusqlite::OptionalExtension;
    let database = rig.root.join("opencode2-server/data/opencode/opencode.db");
    let native = native.to_owned();
    let (stopped, answer) = tokio::sync::oneshot::channel();
    let watcher = std::thread::spawn(move || {
        let result = (|| {
            let db = rusqlite::Connection::open(database).map_err(|error| error.to_string())?;
            db.busy_timeout(Duration::from_secs(30))
                .map_err(|error| error.to_string())?;
            let mut running = db
                .prepare(
                    "SELECT id FROM session_message WHERE session_id=?1 AND type='compaction' \
                     AND json_extract(data,'$.status')='running'",
                )
                .map_err(|error| error.to_string())?;
            let deadline = std::time::Instant::now() + Duration::from_secs(30);
            let id = loop {
                if let Some(id) = running
                    .query_row([&native], |row| row.get::<_, String>(0))
                    .optional()
                    .map_err(|error| error.to_string())?
                {
                    break id;
                }
                if std::time::Instant::now() >= deadline {
                    return Err("OpenCode recorded no running compaction".into());
                }
                std::thread::yield_now();
            };
            let stopped = std::process::Command::new("kill")
                .args(["-TERM", &pid.to_string()])
                .status()
                .map_err(|error| error.to_string())?;
            if !stopped.success() {
                return Err(format!("kill -TERM failed for OpenCode pid {pid}"));
            }
            let mut failed = db
                .prepare("SELECT json_extract(data,'$.status') FROM session_message WHERE id=?1")
                .map_err(|error| error.to_string())?;
            loop {
                let status: Option<String> = failed
                    .query_row([&id], |row| row.get(0))
                    .optional()
                    .map_err(|error| error.to_string())?
                    .flatten();
                match status.as_deref() {
                    Some("failed") => return Ok(id),
                    Some("completed") => {
                        return Err(
                            "OpenCode completed instead of interrupting the compaction".into()
                        )
                    }
                    _ if std::time::Instant::now() < deadline => std::thread::yield_now(),
                    _ => return Err("OpenCode did not record the compaction as failed".into()),
                }
            }
        })();
        let _ = stopped.send(result);
    });
    (watcher, answer)
}

type ReadGate = std::sync::Arc<(std::sync::Mutex<bool>, std::sync::Condvar)>;

/// Occupy every reader in the runner store's pool, so OpenCode's request for the marker's
/// text stays in flight until `release_reads`. This changes no host state; it only makes
/// the interruption's timing deterministic.
fn hold_runner_reads(rig: &Rig) -> (ReadGate, Vec<std::thread::JoinHandle<()>>) {
    let gate = ReadGate::default();
    let (entered, all_entered) = std::sync::mpsc::channel();
    let readers: Vec<_> = (0..4)
        .map(|_| {
            let store = rig.store.clone();
            let gate = gate.clone();
            let entered = entered.clone();
            std::thread::spawn(move || {
                store
                    .with_read(|_| {
                        entered.send(()).unwrap();
                        let (open, release) = &*gate;
                        let mut open = open.lock().unwrap();
                        while !*open {
                            open = release.wait(open).unwrap();
                        }
                        Ok(())
                    })
                    .unwrap();
            })
        })
        .collect();
    for _ in 0..4 {
        all_entered
            .recv_timeout(Duration::from_secs(10))
            .expect("a runner store reader did not enter");
    }
    (gate, readers)
}

fn release_reads(gate: &ReadGate, readers: Vec<std::thread::JoinHandle<()>>) {
    let (open, release) = &**gate;
    *open.lock().unwrap() = true;
    release.notify_all();
    for reader in readers {
        reader.join().expect("a runner store reader panicked");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs OpenCode 2.5.1 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_an_interrupted_marker_is_replaced_under_a_new_id() {
    use cortexkit_role_compaction::read::Role;
    use cortexkit_role_compaction::view::{Edit, EditOp, InsertAt, InsertedMessage, View};

    let mc = Arc::new(super::super::test_providers::Mc::default());
    let rig = Rig::start_with("real-opencode2-marker-interrupted", Some(mc)).await;
    let binding = rig.binding("ses_markerinterrupted");
    let mut managed = plan(&["aft", "prefrontal-core"]);
    managed["compaction_item"] = json!({"provider": "magic-context", "preset": "head"});
    for (index, (prompt, send)) in [
        ("First turn.", json!({"model": model(), "plan": managed})),
        ("Second turn.", json!({})),
    ]
    .into_iter()
    .enumerate()
    {
        let mut send = send;
        send["prompt"] = json!(prompt);
        send["send_id"] = json!(format!("interrupted-{index}"));
        let status = rig.turn(&binding, send).await;
        assert_eq!(status["state"], "completed", "{prompt}: {status}");
    }

    // The provider cuts the first turn. Apply its view at the store boundary so no model
    // step can ask for this cut's marker before the explicit ask below.
    let mut provider = binding.clone();
    provider.role_versions = Some(std::collections::BTreeMap::from([(
        "compaction-runner".to_owned(),
        "v1".to_owned(),
    )]));
    provider.principal = Some(subc_protocol::Principal::Reserved {
        module_id: "magic-context".into(),
    });
    let provider_call = |method: &'static str, params: Value| {
        let runner = rig.runner.clone();
        let provider = provider.clone();
        async move {
            let body = json!({"method": method, "params": params}).to_string();
            let text = runner
                .dispatch(&provider, body.as_bytes())
                .await
                .unwrap_or_else(|refusal| panic!("{method} refused: {refusal:?}"));
            serde_json::from_str::<Value>(&text).unwrap()
        }
    };
    let page = provider_call(
        "session.entries",
        json!({"select": {"by": "after"}, "detail": "full"}),
    )
    .await;
    let through = page["entries"]
        .as_array()
        .unwrap_or_else(|| panic!("{page}"))
        .iter()
        .find(|entry| entry["ordinal"] == 2)
        .and_then(|entry| entry["mid"].as_str())
        .unwrap_or_else(|| panic!("no second entry: {page}"))
        .to_owned();
    let view = View::seal(
        1,
        vec![
            Edit::new(
                1,
                EditOp::Insert {
                    at: InsertAt::Start,
                    message: InsertedMessage::new(
                        "head",
                        Role::User,
                        vec!["SUMMARY_MARKER of the first turn.".into()],
                    ),
                },
            ),
            Edit::new(
                1,
                EditOp::Cut {
                    through: through.clone(),
                },
            ),
        ],
    );
    let accepted = provider_call("session.apply_view", json!({"view": view})).await;
    assert_eq!(accepted["answer"], "accepted", "{accepted}");
    let reference = binding.session_ref().unwrap();
    let compaction = rig.runner.compaction().unwrap();
    let mut stored = compaction
        .sessions
        .store_for_test()
        .load(&reference)
        .unwrap();
    let views = Arc::make_mut(&mut stored.views);
    views.applied = views.pending.take();
    assert!(views.applied.is_some(), "the provider handed over no view");
    compaction
        .sessions
        .store_for_test()
        .put(&reference, &stored)
        .unwrap();

    // Keep recovery and event-driven passes from retrying before the failed row has been
    // taken out of the notice window below. The explicit ask still uses the real host.
    rig._watcher.abort();
    rig.running.driver().keep_stream_down(true);
    let native = native_of(&rig, &binding);
    let session = rig.runner.session(&reference).unwrap().unwrap();
    let host = rig.runner.host_for(&session).unwrap().clone();
    let handle = session.host.clone().unwrap();
    let (transcript, entries, window) = rig
        .runner
        .compaction_transcript(&reference, &session)
        .await
        .unwrap();
    let markers = host.written_markers(&transcript);
    let failed = host.failed_markers(&transcript);
    let marker = compaction
        .sessions
        .marker_due(
            &reference,
            &markers,
            &failed,
            &entries,
            window.as_ref(),
            1,
            || host.marker_id(),
            |through, checkpoint| host.standing_marker(&transcript, through, checkpoint),
        )
        .await
        .unwrap()
        .expect("the applied cut needs a marker");
    let pid = rig.running.server_pid().await.expect("a running server");
    let (read_gate, readers) = hold_runner_reads(&rig);
    let (watcher, interrupted) = stop_at_running_compaction(&rig, &native, pid);
    // A refusal or a lost answer is fine here: the watcher below proves that this ask
    // started OpenCode's compaction, and the next notice pass is the one under test.
    let _placed = host
        .place_marker(&session.key, &handle.id, &marker.id)
        .await;
    let interrupted = interrupted.await.expect("the compaction watcher stopped");
    release_reads(&read_gate, readers);
    watcher.join().expect("the compaction watcher panicked");
    let failed_id =
        interrupted.unwrap_or_else(|error| panic!("the compaction was not interrupted: {error}"));
    let replacement = new_server(&rig, pid).await;
    assert_ne!(replacement, pid, "OpenCode reused the stopped process");

    // The new server kept the failed compaction row it recorded on termination. It remains
    // readable by id, independently of any transcript window.
    let failed = server_api(
        &rig,
        "GET",
        &format!("/api/session/{native}/message/{failed_id}"),
        None,
    )["data"]
        .clone();
    assert_eq!(failed["status"], "failed", "{failed}");
    assert_eq!(failed["reason"], "manual", "{failed}");
    // A graceful stop calls the cancellation "aborted"; a reboot calls its interruption
    // "compaction.interrupted". Both leave a failed row whose id OpenCode refuses to reuse.
    assert_eq!(failed["error"]["type"], "aborted", "{failed}");
    assert_eq!(
        failed["error"]["message"], "Compaction cancelled",
        "{failed}"
    );
    let stored = compaction
        .sessions
        .store_for_test()
        .load(&reference)
        .unwrap();
    assert_eq!(
        stored
            .views
            .marker
            .as_ref()
            .map(|marker| marker.id.as_str()),
        Some(failed_id.as_str()),
        "a notice pass retried before the failed row was hidden from that pass's rows"
    );

    // Model a marker that failed long before the rows a later notice pass reads. OpenCode
    // still holds it by id, but the runner's kept window no longer lists it.
    rig.running.driver().bring_in(&native).await.unwrap();
    assert!(
        rig.running.host().miss_kept_row(&native, &failed_id).await,
        "the kept window did not hold the failed marker"
    );
    let notice_rows = host
        .transcript_after(&session.key, &handle.id, Some(&through))
        .await
        .unwrap()
        .expect("the cut is still in the session");
    assert!(
        !host.failed_markers(&notice_rows).contains(&failed_id),
        "the failed marker is still among the notice pass's rows"
    );

    // The next write starts a notice pass. OpenCode refuses the old id with 409; the runner
    // must read that one failed row by id, renew the id, and ask again in the same pass.
    rig.running.driver().keep_stream_down(false);
    let status = rig
        .turn(
            &binding,
            json!({"prompt": "Third turn after the interruption.", "send_id": "interrupted-2"}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
    let completed = loop {
        let now = rows(&rig, &native);
        if let Some(marker) = now
            .iter()
            .find(|row| row["type"] == "compaction" && row["status"] == "completed")
        {
            break marker.clone();
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "no replacement compaction marker completed: {now:?}"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    };
    assert_ne!(completed["id"], failed_id, "the failed id was reused");
    let failed = server_api(
        &rig,
        "GET",
        &format!("/api/session/{native}/message/{failed_id}"),
        None,
    )["data"]
        .clone();
    assert_eq!(failed["status"], "failed", "{failed}");
    rig.running.shutdown().await;
}
