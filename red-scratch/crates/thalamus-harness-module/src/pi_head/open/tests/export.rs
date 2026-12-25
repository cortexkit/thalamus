//! `session.export` on a real Pi head: a head with two turns, a notice delivered
//! alongside a tool result, a plan-template send and a steer is refused while a send waits and while a turn
//! runs, then exported held and idle. The file is a copy of Pi's journal up to its last
//! complete line, the live journal only read, and the side file lists each send. With
//! `THALAMUS_RECORD_DIR` set (a folder relative to the repository root), the export, its
//! side file, the answer and every page of the session's `session.entries` are recorded
//! there under `pi/`, with the test's scratch folder replaced by `/scratch`.
use super::*;
use crate::runner::export::{
    assert_exported_calls, forget_test_pin, record_entries, record_sample,
    test_folder::{self, highest_prefixed, written},
    SESSION_BUSY, SESSION_EXPORT, SESSION_NOT_HELD,
};
use sha2::{Digest, Sha256};

/// Sends `params` as `binding`, waits for Pi to settle the turn it starts and for the
/// runner to end its run, and answers the run's status.
async fn turn(
    runner: &crate::runner::Runner,
    binding: &crate::runner::Binding,
    pi: &mut RealPi,
    params: Value,
) -> Value {
    let mark = pi.events.len();
    let sent = went_out(runner, binding, &params).await;
    let RealPi { rx, events, .. } = pi;
    wait(events, rx, |e| e["type"] == "agent_settled", "a turn", mark);
    run_end(runner, binding, &sent["run_id"]).await
}

/// `session.export` of the route's own session, as `binding`.
async fn export(
    runner: &crate::runner::Runner,
    binding: &crate::runner::Binding,
) -> Result<Value, crate::runner::Refusal> {
    // Exports go to the shared test folder only with the runner test seams switched on.
    thalamus_harness_runner::test_seams::switch_on();
    let params = json!({"session_ref": binding.session_ref().unwrap()});
    call_as(runner, binding, SESSION_EXPORT, params).await
}

/// The test runs on a thread with an 8 MiB stack. In a debug build the Pi head's attach path
/// polled from this test's own thread needs a little over the default 2 MiB (measured
/// 2026-11-07: it overflows at 2 MiB and passes at 3 MiB). A release build of the same test
/// passes on a 512 KiB stack, so production, which runs release code on the runtime's 2 MiB
/// worker threads, has ample room; only the unoptimized test frames are this large.
#[test]
#[ignore = "needs a real Pi install (PI_BIN) and python3"]
fn real_pi_head_exports_for_broca() {
    std::thread::Builder::new()
        .name("real_pi_head_exports_for_broca".into())
        .stack_size(8 << 20)
        .spawn(|| {
            tokio::runtime::Builder::new_multi_thread()
                .worker_threads(4)
                .enable_all()
                .build()
                .unwrap()
                .block_on(exports_for_broca())
        })
        .unwrap()
        .join()
        .unwrap();
}

async fn exports_for_broca() {
    use crate::runner::test_providers::{attach_to_runner, Mc};
    let f = fixture();
    f.source.senders.store(true, Ordering::SeqCst);
    f.source.compaction.store(true, Ordering::SeqCst);
    attach_to_runner(&f.endpoint.runner, &f.store, &Arc::new(Mc::default()));
    f.provider.tool_replies.lock().unwrap().insert(
        ("aft".into(), "bash".into()),
        json!({"content":[{"type":"text","text":"PROBE_TOOL"}]}),
    );
    let mut pi = start_real_pi(&f).await;
    let port = pi.port;
    let session = pi.session.clone();
    let runner = f.endpoint.runner.clone();
    let core = head_binding(&session, "prefrontal-core");
    let notifier = head_binding(&session, "notifier");
    let plan = head_plan(true, false, true);
    let identity = crate::runner::plan::identity(plan.as_object().unwrap()).unwrap();
    call_as(
        &runner,
        &core,
        "session.adopt",
        json!({"send_id": format!("adopt:{identity}"), "plan": plan}),
    )
    .await
    .unwrap_or_else(|refusal| panic!("session.adopt refused: {refusal:?}"));
    let reference = core.session_ref().unwrap();
    let model = json!({"provider": "probe", "model": "probe"});

    // While the notifier's reminder waits for a tool result, the owner isn't holding the
    // session: refused, and nothing is written.
    let ride = json!({"send_id": "ride", "prompt": "RIDE_REMINDER", "delivery": ["tool_result"]});
    let waiting = call_as(&runner, &notifier, "session.send", ride.clone())
        .await
        .unwrap();
    assert_eq!(waiting["state"], "pending", "{waiting}");
    let refusal = export(&runner, &core).await.unwrap_err();
    assert_eq!(refusal.code, SESSION_NOT_HELD, "{refusal:?}");
    assert_eq!(
        refusal.detail.as_ref().unwrap()["condition"],
        "send_waiting"
    );
    assert!(written(&session).is_empty(), "{:?}", written(&session));

    // The first turn calls a tool, whose result the reminder rides.
    let status = turn(
        &runner,
        &core,
        &mut pi,
        json!({"send_id": "first", "prompt": "TOOL_TURN go", "model": model}),
    )
    .await;
    assert_eq!(status["state"], "completed", "{status}");
    let rode = call_as(&runner, &notifier, "session.send", ride)
        .await
        .unwrap();
    let call_key = rode["delivered"]["call_key"].clone();
    assert!(call_key.is_string(), "the reminder rode no call: {rode}");
    // The second turn, with the caller's own id.
    let status = turn(
        &runner,
        &core,
        &mut pi,
        json!({"send_id": "second", "prompt": "SECOND_TURN", "client_message_id": "cmid-2"}),
    )
    .await;
    assert_eq!(status["state"], "completed", "{status}");
    // The notifier's plan template starts a run of its own, marked as its notice.
    let digest = cortexkit_role_llm_runner::delivery_order::template_digest(&note_template());
    let mark = pi.events.len();
    let note = went_out(
        &runner,
        &notifier,
        &json!({"send_id": "note-3", "delivery": ["idle_start"], "notice": true,
            "template": {"id": "note", "digest": digest, "slots": {"n": 3}}}),
    )
    .await;

    {
        let RealPi { rx, events, .. } = &mut pi;
        wait(
            events,
            rx,
            |e| e["type"] == "agent_settled",
            "the note's turn",
            mark,
        );
    }
    let status = run_end(&runner, &core, &note["run_id"]).await;
    assert_eq!(status["state"], "completed", "{status}");

    // While core's turn runs (the stand-in model holds its reply), the export is refused
    // busy and nothing is written; core steers the running turn.
    let mark = pi.events.len();
    let held = went_out(
        &runner,
        &core,
        &json!({"send_id": "held", "prompt": "CORE_TURN HOLD_TURN"}),
    )
    .await;
    let refusal = export(&runner, &core).await.unwrap_err();
    assert_eq!(refusal.code, SESSION_BUSY, "{refusal:?}");
    assert_eq!(refusal.detail.as_ref().unwrap()["condition"], "run_active");
    assert!(written(&session).is_empty(), "{:?}", written(&session));
    call_as(
        &runner,
        &core,
        "session.send",
        json!({"send_id": "steer", "prompt": "STEER_TURN", "delivery": ["steer"]}),
    )
    .await
    .unwrap();
    {
        let RealPi { rx, events, .. } = &mut pi;
        wait(
            events,
            rx,
            |e| {
                e["type"] == "queue_update"
                    && e["steering"].as_array().is_some_and(|queued| {
                        queued
                            .iter()
                            .any(|text| text.as_str().is_some_and(|t| t.contains("STEER_TURN")))
                    })
            },
            "Pi to queue core's steer in the running turn",
            mark,
        );
        release_held_reply(port);
        wait(
            events,
            rx,
            |e| e["type"] == "agent_settled",
            "core's held turn",
            mark,
        );
    }
    let status = run_end(&runner, &core, &held["run_id"]).await;
    assert_eq!(status["state"], "completed", "{status}");
    // Re-sending the steer now answers how it went out: a model step carried it, so its
    // delivery is settled and the export's side file can list it.
    went_out(
        &runner,
        &core,
        &json!({"send_id": "steer", "prompt": "STEER_TURN", "delivery": ["steer"]}),
    )
    .await;

    // A second tool dispatch remains pinned; the first stands for a pre-pin dispatch.
    let status = turn(
        &runner,
        &core,
        &mut pi,
        json!({"send_id": "pinned", "prompt": "TOOL_TURN pinned"}),
    )
    .await;
    assert_eq!(status["state"], "completed", "{status}");
    forget_test_pin(
        &f._dir.path().join("store.db"),
        &reference,
        call_key.as_str().unwrap(),
    );

    // Only the owner exports.
    let refusal = export(&runner, &notifier).await.unwrap_err();
    assert_eq!(refusal.code, "scope_owner_mismatch", "{refusal:?}");

    let record = runner.session(&reference).unwrap().unwrap();
    let Some(crate::runner::store::harness_content::ContentLocator::Pi { file: journal, .. }) =
        record.content.clone()
    else {
        panic!("no Pi journal recorded: {:?}", record.content);
    };
    let live = std::fs::read(&journal).unwrap();
    let reply = export(&runner, &core)
        .await
        .unwrap_or_else(|refusal| panic!("{refusal:?}"));
    let mut members: Vec<&String> = reply.as_object().unwrap().keys().collect();
    members.sort();
    assert_eq!(
        members,
        ["bytes", "newest_mid", "path", "sha256", "tag_floor"],
        "{reply}"
    );
    let path = PathBuf::from(reply["path"].as_str().unwrap());
    assert_eq!(path.parent(), Some(test_folder::shared().as_path()));
    assert_eq!(path.extension().and_then(|e| e.to_str()), Some("jsonl"));
    let copy = std::fs::read(&path).unwrap();
    // Pi is idle, so its journal ends with a complete line, and the copy is all of it.
    assert_eq!(live.last(), Some(&b'\n'));
    assert_eq!(copy, live, "the copy isn't Pi's journal");
    assert_eq!(
        std::fs::read(&journal).unwrap(),
        live,
        "the live journal changed"
    );
    let hex = |bytes: &[u8]| -> String {
        Sha256::digest(bytes)
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect()
    };
    assert_eq!(reply["sha256"], hex(&copy));
    assert_eq!(reply["bytes"], json!(copy.len()));
    let entries: Vec<Value> = copy
        .split(|byte| *byte == b'\n')
        .filter(|line| !line.is_empty())
        .map(|line| serde_json::from_slice(line).unwrap())
        .collect();
    let calls = assert_exported_calls(&runner, &core, &reply, &entries).await;
    assert!(
        calls.iter().any(|call| call.get("schema_pin").is_some()),
        "{calls:?}"
    );
    assert!(
        calls.iter().any(|call| call.get("schema_pin").is_none()),
        "{calls:?}"
    );
    let newest = runner.newest_stored_mid(&reference).unwrap();
    assert_eq!(reply["newest_mid"], json!(newest), "{reply}");
    assert!(
        entries
            .iter()
            .any(|entry| entry["id"] == reply["newest_mid"]),
        "the copy lacks the newest entry: {reply}"
    );
    let shown = captures(port)
        .iter()
        .filter_map(|capture| highest_prefixed(&capture["body"]["messages"].to_string()))
        .max()
        .expect("no request showed a part number");
    let floor = reply["tag_floor"]
        .as_u64()
        .expect("a numbered session has a floor");
    assert!(floor >= shown, "floor {floor} is below the shown {shown}");

    // The side file lists every send that wrote an entry, by that entry, and the ride by
    // the call it rode.
    let stem = path.file_stem().unwrap().to_str().unwrap();
    let side = path.with_file_name(format!("{stem}.sends.json"));
    let listed: Vec<Value> = serde_json::from_slice(&std::fs::read(&side).unwrap()).unwrap();
    let mid = |text: &str| -> Value {
        let found: Vec<&Value> = entries
            .iter()
            .filter(|entry| {
                (entry["type"] == "custom_message" || entry["message"]["role"] == "user")
                    && entry.to_string().contains(text)
            })
            .collect();
        assert_eq!(found.len(), 1, "{text}: {found:?}");
        found[0]["id"].clone()
    };
    assert_eq!(
        listed,
        vec![
            json!({"call_key": call_key, "send_id": "ride", "sender": "notifier",
                "delivered_as": "tool_result", "text": "RIDE_REMINDER"}),
            json!({"mid": mid("TOOL_TURN go"), "send_id": "first", "sender": "prefrontal-core",
                "delivered_as": "idle_start"}),
            json!({"mid": mid("SECOND_TURN"), "send_id": "second", "client_message_id": "cmid-2",
                "sender": "prefrontal-core", "delivered_as": "idle_start"}),
            json!({"mid": mid("NOTE 3"), "send_id": "note-3", "sender": "notifier",
                "marks": {"notice": true}, "template": "note", "delivered_as": "idle_start"}),
            json!({"mid": mid("CORE_TURN HOLD_TURN"), "send_id": "held",
                "sender": "prefrontal-core", "delivered_as": "idle_start"}),
            json!({"mid": mid("STEER_TURN"), "send_id": "steer", "sender": "prefrontal-core",
                "delivered_as": "steer"}),
            json!({"mid": mid("TOOL_TURN pinned"), "send_id": "pinned", "sender": "prefrontal-core",
                "delivered_as": "idle_start"}),
        ],
        "{}",
        serde_json::to_string_pretty(&listed).unwrap()
    );
    record_sample("pi", &reply, &[pi.root.path()]);
    let mut compaction = head_binding(&session, "magic-context");
    compaction.role_versions = Some(std::collections::BTreeMap::from([(
        "compaction-runner".to_owned(),
        "v1".to_owned(),
    )]));
    record_entries(&runner, &compaction, "pi", &[pi.root.path()]).await;

    // Pi writes a line at a time: a line it hasn't finished is left out of the copy, and
    // the live journal keeps it.
    let torn = br#"{"type":"message","id":"torn-entry","parentId":"#;
    std::fs::OpenOptions::new()
        .append(true)
        .open(&journal)
        .and_then(|mut file| std::io::Write::write_all(&mut file, torn))
        .unwrap();
    let reply = export(&runner, &core)
        .await
        .unwrap_or_else(|refusal| panic!("{refusal:?}"));
    let cut = std::fs::read(reply["path"].as_str().unwrap()).unwrap();
    assert_eq!(cut, live, "the copy took the unfinished line");
    assert_eq!(reply["bytes"], json!(live.len()));
    let mut kept = live.clone();
    kept.extend_from_slice(torn);
    assert_eq!(
        std::fs::read(&journal).unwrap(),
        kept,
        "the live journal changed"
    );
}
