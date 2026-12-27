use super::*;
use crate::neutral::views::Moved;
use crate::runner::harness_move::broca;
use crate::runner::harness_move::reverse;
use crate::runner::harness_move::spool;
use crate::runner::harness_move::state;
use crate::runner::harness_move::Direction;
use crate::runner::harness_move::Translate;
use crate::runner::host::CLAUDE_CODE;
use crate::runner::route_session_ref;
use crate::runner::Refusal;
use crate::runner_snapshot;
use base64::{engine::general_purpose::STANDARD, Engine};
use files::Files;
use serde_json::json;
use serde_json::Value;
use sha2::{Digest, Sha256};
use state::Phase;
use std::path::PathBuf;
use std::sync::Arc;
use std::{path::Path, sync::atomic::Ordering};
use subc_protocol::Principal;
use transcript::MoveList;
use uuid::Uuid;

#[path = "app_flow/reply_method.rs"]
mod reply_method;
#[path = "app_flow/status.rs"]
mod status;

const MC: &str = "magic-context";

async fn app_source(active: bool) -> (Fixture, Binding, Translate) {
    let direction = Direction::ToClaude;
    let f = crate::runner::stand_in::fixture_for_harness_move(
        direction.source().unwrap(),
        direction.target(),
    );
    let result = source_with_fixture(direction, active, f, !active).await;
    result
        .0
        .runner
        .set_harness_move_root(result.0._dir.path().to_path_buf());
    result
}

fn params(request: &Translate) -> Value {
    let mut params = serde_json::to_value(request).unwrap();
    params.as_object_mut().unwrap().remove("session_ref");
    params
}

fn caller(binding: &Binding, module_id: &str) -> Binding {
    let mut binding = binding.clone();
    binding.principal = Some(Principal::Reserved {
        module_id: module_id.into(),
    });
    binding
}

async fn call(
    f: &Fixture,
    binding: &Binding,
    method: &str,
    params: Value,
    sample: &str,
) -> Result<Value, Refusal> {
    let request = json!({"method": method, "params": params});
    assert_eq!(operation(request.to_string().as_bytes()), Some(method));
    let answer = match admit(
        method,
        binding.principal.as_ref(),
        binding.stamp.is_some(),
        Some(binding),
    ) {
        Ok(route) => {
            Box::pin(serve_route(
                &f.runner,
                route,
                request.to_string().as_bytes(),
            ))
            .await
        }
        Err(refusal) => Err(refusal),
    };
    if !sample.is_empty() {
        // The reply body as the module frames it: `list_page` answers Magic Context on the
        // compaction-runner route bare (`cortexkit-role-compaction` W1.1); the other operations
        // carry llm-runner's envelope (`wire.rs`).
        let body = match &answer {
            Ok(result) if method == LIST_PAGE => result.clone(),
            Ok(result) => json!({"result": result}),
            Err(refusal) => json!(refusal),
        };
        record_sample(sample, request, body);
    }
    answer
}

fn record_sample(sample: &str, request: Value, reply: Value) {
    let Some(dir) = std::env::var_os("THALAMUS_SWITCH_OPS_SAMPLES") else {
        return;
    };
    let dir = PathBuf::from(dir);
    std::fs::create_dir_all(&dir).unwrap();
    for (suffix, value) in [("request", request), ("reply", reply)] {
        std::fs::write(
            dir.join(format!("{sample}.{suffix}.json")),
            serde_json::to_vec_pretty(&value).unwrap(),
        )
        .unwrap();
    }
}

fn reject_repeat_writes(f: &Fixture) {
    f.store.with_conn_fenced(|tx| tx.execute_batch(
        "CREATE TRIGGER test_move_repeat_no_reply_update BEFORE UPDATE ON runner_move_reply
           BEGIN SELECT RAISE(ABORT, 'repeated operation rewrote the move'); END;
         CREATE TRIGGER test_move_repeat_no_import_update BEFORE UPDATE ON harness_runner_pending_import
           BEGIN SELECT RAISE(ABORT, 'repeated operation rewrote the import'); END;",
    )).unwrap();
}

fn allow_move_updates(f: &Fixture) {
    f.store.with_conn_fenced(|tx| tx.execute_batch(
        "DROP TRIGGER test_move_repeat_no_reply_update; DROP TRIGGER test_move_repeat_no_import_update;",
    )).unwrap();
}

async fn freeze(f: &Fixture, owner: &Binding, busy: bool, sample: &str) -> Value {
    let answer = call(f, owner, FREEZE, json!({}), sample).await.unwrap();
    assert_eq!(answer["frozen"], true, "{answer}");
    assert_eq!(answer["busy"], busy, "{answer}");
    // A busy answer names what it waits on; an idle one carries nothing more.
    assert_eq!(answer.get("blocker").is_some(), busy, "{answer}");
    answer
}

fn restart(f: &mut Fixture) {
    f.restart();
    f.runner.set_harness_move_root(f._dir.path().to_path_buf());
}

/// A live call row left on a run that has ended doesn't hold the chat busy: an ended
/// run has no call in flight, even when its reply was never taken in.
#[tokio::test]
async fn app_harness_move_freeze_ignores_a_live_call_left_on_an_ended_run() {
    let (f, owner, request) = app_source(true).await;
    let reference = &request.session_ref;
    f.observe(reference).await;
    // The fixture's first turn, marked ended as a run whose reply was never taken in is.
    let run: String = f
        .store
        .with_conn_fenced(|tx| {
            let run: String = tx.query_row(
                "SELECT run_id FROM harness_runner_run WHERE session_ref=?1 ORDER BY seq DESC LIMIT 1",
                [reference],
                |row| row.get(0),
            )?;
            tx.execute(
                "UPDATE harness_runner_run SET summary=json_set(summary,'$.state','completed')
                 WHERE session_ref=?1 AND run_id=?2",
                rusqlite::params![reference, run],
            )?;
            Ok(run)
        })
        .unwrap();
    f.store
        .with_conn_fenced(|tx| {
            tx.execute(
                "INSERT INTO harness_runner_live_call(session_ref,run_id,native_mid,position,tool_call_id,record)
                 VALUES (?1,?2,'msg_never_stored',0,'call_old','{}')",
                rusqlite::params![reference, run],
            )
        })
        .unwrap();
    freeze(&f, &owner, false, "").await;
}

/// A busy freeze names the call it waits on: a live call on a run still open.
#[tokio::test]
async fn app_harness_move_freeze_names_the_call_it_waits_on() {
    let (f, owner, request) = app_source(true).await;
    let reference = &request.session_ref;
    f.observe(reference).await;
    let run: String = f
        .store
        .with_conn_fenced(|tx| {
            let run: String = tx.query_row(
                "SELECT run_id FROM harness_runner_run WHERE session_ref=?1 ORDER BY seq DESC LIMIT 1",
                [reference],
                |row| row.get(0),
            )?;
            tx.execute(
                "UPDATE harness_runner_run SET summary=json_set(summary,'$.state','active')
                 WHERE session_ref=?1 AND run_id=?2",
                rusqlite::params![reference, run],
            )?;
            tx.execute(
                "INSERT INTO harness_runner_live_call(session_ref,run_id,native_mid,position,tool_call_id,record)
                 VALUES (?1,?2,'msg_running',0,'call_running','{\"name\":\"peer_send\"}')",
                rusqlite::params![reference, run],
            )?;
            Ok(run)
        })
        .unwrap();
    let answer = freeze(&f, &owner, true, "freeze-busy-call").await;
    assert_eq!(
        answer["blocker"],
        json!({"code": "tool_call_in_flight", "text": "the session has a held or in-flight tool call",
            "run_id": run, "call_id": "call_running", "tool": "peer_send"}),
        "{answer}"
    );
}

#[tokio::test]
async fn app_harness_move_freeze_drains_already_accepted_sends() {
    let (mut f, owner, request) = app_source(true).await;
    let reference = &request.session_ref;
    f.observe(reference).await;
    let mut before_freeze = send("Before the freeze", "before-freeze");
    before_freeze["delivery"] = json!(["idle_start"]);
    let queued = f.call(&owner, "session.send", before_freeze).await.unwrap();
    assert_eq!(queued["state"], "pending", "{queued}");
    freeze(&f, &owner, true, "freeze-busy").await;
    freeze(&f, &owner, true, "").await;
    let mut translate = params(&request);
    let source = f.runner.session(reference).unwrap().unwrap();
    let newest = f
        .runner
        .store
        .read(reference, |tx| tx.entry_catalog(&source.lineage))
        .unwrap()
        .last_mid
        .unwrap();
    translate["through_mid"] = json!(newest);
    record_refusal(
        "session_busy",
        &call(&f, &owner, TRANSLATE, translate, "translate-busy")
            .await
            .unwrap_err(),
    );

    for who in [
        &owner,
        &caller(&owner, "magic-context"),
        &caller(&owner, "another-module"),
    ] {
        let refusal = f
            .call(who, "session.send", send("After freeze", "after-freeze"))
            .await
            .unwrap_err();
        assert_eq!(refusal.code, "session_moving");
        assert!(refusal.message.contains("Try again"));
    }
    f.host
        .answer(&f.host.only(), "First finished after the freeze");
    f.observe(reference).await;
    f.handover_finished(reference).await;
    assert!(f.host.session(|host| host
        .rows
        .iter()
        .any(|message| message["text"] == "Before the freeze")));
    freeze(&f, &owner, true, "").await;
    f.host
        .answer(&f.host.only(), "Queued turn finished under the freeze");
    f.observe(reference).await;
    freeze(&f, &owner, false, "freeze-idle").await;

    restart(&mut f);
    freeze(&f, &owner, false, "").await;
    let refused = f
        .call(
            &owner,
            "session.send",
            send("After restart", "after-restart"),
        )
        .await
        .unwrap_err();
    assert_eq!(refused.code, "session_moving");
    record_sample(
        "send-during-freeze",
        json!({"method": "session.send", "params":send("After restart", "after-restart")}),
        json!(refused),
    );
    // The stand-in can translate the transcript, but it doesn't run the host's
    // compaction hook. Give the idle source its provider after the normal turns drain.
    let mut source = f.runner.session(reference).unwrap().unwrap();
    source.compaction = Some(fake_compaction());
    f.runner
        .store
        .write(reference, |tx| tx.put_session(&source, f.runner.now()))
        .unwrap();
    let newest = f
        .runner
        .store
        .read(reference, |tx| tx.entry_catalog(&source.lineage))
        .unwrap()
        .last_mid
        .unwrap();
    let mut translate = params(&request);
    translate["through_mid"] = json!(newest);
    call(&f, &owner, TRANSLATE, translate, "").await.unwrap();
}

#[tokio::test]
async fn app_harness_move_broca_seals_and_aborts_across_restart() {
    // Exports go to the shared test folder only with the runner test seams switched on.
    thalamus_harness_runner::test_seams::switch_on();
    let (mut f, owner, mut request) = app_source(false).await;
    seed_broca_source_numbers(&f, &request.session_ref, 0);
    request.to = broca::HARNESS.into();
    request.session_name = None;
    let translate = params(&request);
    let refusal = call(&f, &owner, TRANSLATE, translate.clone(), "broca-not-frozen")
        .await
        .unwrap_err();
    assert_eq!(refusal.code, "harness_move_not_frozen");
    freeze(&f, &owner, false, "").await;

    let mut wrong_cut = translate.clone();
    wrong_cut["through_mid"] = json!("stale-mid");
    let refusal = call(&f, &owner, TRANSLATE, wrong_cut, "broca-newer-message")
        .await
        .unwrap_err();
    assert_eq!(refusal.code, "harness_move_newer_message");
    let mut named = translate.clone();
    named["session_name"] = json!("ses_unused");
    let refusal = call(&f, &owner, TRANSLATE, named, "broca-session-name")
        .await
        .unwrap_err();
    assert_eq!(refusal.code, "invalid_params");

    let answer = call(&f, &owner, TRANSLATE, translate.clone(), "broca-translate")
        .await
        .unwrap();
    let export = Path::new(answer["source"]["path"].as_str().unwrap());
    let map = Path::new(answer["source_map"]["path"].as_str().unwrap());
    assert_eq!(
        export.parent(),
        Some(crate::runner::export::test_folder::shared().as_path())
    );
    let bytes = std::fs::read(export).unwrap();
    let map_bytes = std::fs::read(map).unwrap();
    let native: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(
        answer,
        json!({
            "source": {"harness":"opencode2", "session":native["info"]["id"],
                "path":export, "sha256":format!("{:x}", Sha256::digest(&bytes))},
            "source_map": {"path":map, "sha256":format!("{:x}", Sha256::digest(&map_bytes))},
            "tag_floor":0,
        })
    );
    record_broca_file("broca-opencode2-export.json", &bytes);
    record_broca_file("broca-source-map.json", &map_bytes);

    let mc = caller(&owner, MC);
    let list_page = json!({"list_id":"sealed-at-destination","offset":0,"limit":100});
    let refusal = call(&f, &mc, LIST_PAGE, list_page, "broca-list-page")
        .await
        .unwrap_err();
    assert_eq!(refusal.code, "harness_move_served_by_destination");
    let view = json!({"session_id_new":"ses_broca","view":{},"tag_checkpoint":1});
    let refusal = call(&f, &owner, INSTALL_VIEW, view, "broca-install-view")
        .await
        .unwrap_err();
    assert_eq!(refusal.code, "harness_move_served_by_destination");
    let refusal = call(
        &f,
        &owner,
        TRANSLATE,
        json!({"to":"claude-code", "model":translate["model"],
        "through_mid":translate["through_mid"], "session_name":"ses_broca"}),
        "broca-other-move",
    )
    .await
    .unwrap_err();
    assert_eq!(refusal.code, "session_moving");

    restart(&mut f);
    assert!(f
        .runner
        .store
        .cuts
        .gate
        .check(&request.session_ref)
        .is_err());
    reject_repeat_writes(&f);
    assert_eq!(
        call(&f, &owner, TRANSLATE, translate, "broca-repeat")
            .await
            .unwrap(),
        answer
    );
    assert_eq!(std::fs::read(export).unwrap(), bytes);
    assert_eq!(std::fs::read(map).unwrap(), map_bytes);
    allow_move_updates(&f);
    assert_eq!(
        call(&f, &owner, ABORT, json!({}), "broca-abort")
            .await
            .unwrap(),
        json!({"aborted":true})
    );
    assert!(!export.exists() && !map.exists());
    assert!(f.runner.store.cuts.gate.check(&request.session_ref).is_ok());
    assert!(f.runner.check_move_intake(&request.session_ref).is_ok());
    assert_eq!(
        call(&f, &owner, ABORT, json!({}), "").await.unwrap(),
        json!({"aborted":false})
    );
}

fn seed_broca_source_numbers(f: &Fixture, reference: &str, checkpoint: u64) {
    let session = f.runner.session(reference).unwrap().unwrap();
    f.runner
        .store
        .write(reference, |tx| {
            let entries = tx.full_entry_index(&session.lineage)?.entries;
            let numbers: Vec<_> = (checkpoint + 1..)
                .zip(entries)
                .map(|(tag, entry)| (entry.mid, Some((tag, tag))))
                .collect();
            assert!(numbers.len() >= 2);
            assert_eq!(
                tx.seed_message_numbers(&session.lineage, &numbers, true)?,
                numbers.len()
            );
            Ok(())
        })
        .unwrap();
}

fn append_runner_send(
    tx: &crate::runner::store::Tx<'_>,
    lineage: &str,
    profile: &str,
    mid: &str,
    written_at: u64,
) -> rusqlite::Result<()> {
    use crate::runner::store::entries::{EntryInput, SourceCheckpoint};

    let raw = json!({"id":mid,"type":"user","time":{"created":written_at},
        "text":"Delivered on a model request"});
    tx.append_entries_as(
        profile,
        lineage,
        &[EntryInput {
            mid,
            raw: &raw.to_string(),
            written_at,
            role: "user",
            parent_mid: None,
            origin: "runner",
            host_semantic_digest: "",
            entry_digest: "",
            run_id: None,
            delivered_as: None,
            anchor_mid: None,
            tag_rendered: false,
        }],
        SourceCheckpoint::default(),
    )?;
    Ok(())
}

fn runner_send_mid() -> String {
    crate::runner::tool_result::entry_mid("ride-with-no-host-row")
}

async fn app_opencode_with_runner_send(merge: bool) -> (Fixture, Binding, Translate) {
    let (f, owner, mut request) = app_source(false).await;
    let reference = &request.session_ref;
    if merge {
        f.host.push(json!({"id":"m_next_user","type":"user",
            "time":{"created":9},"text":"Another question"}));
        f.observe(reference).await;
    }
    let session = f.runner.session(reference).unwrap().unwrap();
    let mid = runner_send_mid();
    f.runner
        .store
        .write(reference, |tx| {
            append_runner_send(
                tx,
                &session.lineage,
                crate::compaction::OPENCODE2_SERIALIZER_PROFILE,
                &mid,
                f.runner.now(),
            )
        })
        .unwrap();
    f.host.answer(&f.host.only(), "Newest answer");
    f.observe(reference).await;
    let mut session = f.runner.session(reference).unwrap().unwrap();
    session.compaction = Some(fake_compaction());
    f.runner
        .store
        .write(reference, |tx| tx.put_session(&session, f.runner.now()))
        .unwrap();
    let index = f
        .runner
        .store
        .read(reference, |tx| tx.full_entry_index(&session.lineage))
        .unwrap();
    let runner_at = if merge { 3 } else { 2 };
    assert_eq!(index.entries.len(), runner_at + 2);
    assert_eq!(
        (
            index.entries[runner_at].mid.as_str(),
            index.entries[runner_at].ordinal
        ),
        (mid.as_str(), runner_at as u64 + 1)
    );
    request.through_mid = Some(index.entries.last().unwrap().mid.clone());
    (f, owner, request)
}

#[tokio::test]
async fn app_harness_move_broca_uses_compaction_ordinals_after_a_runner_send() {
    let (f, owner, mut request) = app_opencode_with_runner_send(false).await;
    let reference = &request.session_ref;
    let session = f.runner.session(reference).unwrap().unwrap();
    f.host.compaction.store(true, Ordering::SeqCst);
    let (_, entries, _) = f
        .runner
        .whole_transcript(reference, &session)
        .await
        .unwrap();
    f.host.compaction.store(false, Ordering::SeqCst);
    let [first, answer, newest] = entries.as_slice() else {
        panic!("expected a user and two assistant messages, got {entries:?}");
    };
    assert_eq!((first.ordinal, answer.ordinal, newest.ordinal), (1, 2, 3));

    request.to = broca::HARNESS.into();
    request.session_name = None;
    let map = broca_map(&f, &owner, &request).await;
    assert_eq!(
        map["rows"],
        json!([
            {"id":first.mid, "source_mid":first.mid, "source_entry":first.ordinal},
            {"id":answer.mid, "source_mid":answer.mid, "source_entry":answer.ordinal},
            {"id":newest.mid, "source_mid":newest.mid, "source_entry":newest.ordinal}
        ])
    );
}

async fn broca_map(f: &Fixture, owner: &Binding, request: &Translate) -> Value {
    freeze(f, owner, false, "").await;
    let reply = call(f, owner, TRANSLATE, params(request), "")
        .await
        .unwrap();
    let map = serde_json::from_slice(
        &std::fs::read(reply["source_map"]["path"].as_str().unwrap()).unwrap(),
    )
    .unwrap();
    call(f, owner, ABORT, json!({}), "").await.unwrap();
    map
}

#[tokio::test]
async fn app_harness_move_broca_resolves_a_left_behind_message_from_a_parked_export() {
    let (f, owner, mut request) = app_source(false).await;
    let reference = &request.session_ref;
    let session = f.runner.session(reference).unwrap().unwrap();
    let left = format!("{}-left-behind", request.through_mid.as_deref().unwrap());
    f.runner.set_resume_after_restart(true);
    f.runner
        .exclude_host_message(reference, &left)
        .await
        .unwrap();
    f.host
        .push(json!({"id":left,"type":"user","time":{"created":5},"text":"Resume"}));
    f.host.answer(&f.host.only(), "Newest answer");
    f.observe(reference).await;
    let index = f
        .runner
        .store
        .read(reference, |tx| tx.full_entry_index(&session.lineage))
        .unwrap();
    assert_eq!(index.entries.len(), 3);
    assert!(index.entries.iter().all(|row| row.mid != left));
    let newest = &index.entries[2].mid;
    assert!(left < *newest);
    request.through_mid = Some(newest.clone());
    request.to = broca::HARNESS.into();
    request.session_name = None;

    let before_live = f.host.point_reads.load(Ordering::SeqCst);
    let live_map = broca_map(&f, &owner, &request).await;
    let after_live = f.host.point_reads.load(Ordering::SeqCst);
    assert!(after_live > before_live);
    assert_eq!(live_map["rows"].as_array().unwrap().len(), 3);
    assert_eq!(live_map["rows"][2]["source_mid"], *newest);
    assert_eq!(live_map["rows"][2]["source_entry"], 4);

    let mut session = f.runner.session(reference).unwrap().unwrap();
    let handle = session.host.take().unwrap();
    session.launch.native_id = Some(thalamus_harness::contract::NativeSessionId(handle.id.0));
    session.parked = true;
    f.runner
        .store
        .write(reference, |tx| tx.put_session(&session, f.runner.now()))
        .unwrap();
    f.host.forget();
    assert_eq!(broca_map(&f, &owner, &request).await, live_map);
    assert_eq!(f.host.point_reads.load(Ordering::SeqCst), after_live);
}

/// A summary of the source can end at a message that a restart left behind: the reply that it
/// cut off, or the module's prompt after it. The new harness gets neither, but the list has to
/// name both, or the provider finds no message at the summary's end.
#[tokio::test]
async fn app_harness_move_forward_names_what_a_restart_left_behind() {
    let (f, owner, mut request) = app_source(false).await;
    let reference = &request.session_ref;
    let before = request.through_mid.clone().unwrap();
    let [cut, resumed] = ["1-cut", "2-resumed"].map(|end| format!("{before}-{end}"));
    f.runner.set_resume_after_restart(true);
    for left in [&cut, &resumed] {
        f.runner
            .exclude_host_message(reference, left)
            .await
            .unwrap();
    }
    f.host.push(
        json!({"id":cut,"type":"assistant","time":{"created":5,"completed":5},
        "content":[{"type":"text","text":"HALF-AN-ANSWER"}]}),
    );
    f.host
        .push(json!({"id":resumed,"type":"user","time":{"created":6},"text":"RESUME-PROMPT"}));
    f.host.answer(&f.host.only(), "Newest answer");
    f.observe(reference).await;
    let newest = f.runner.newest_stored_mid(reference).unwrap().unwrap();
    request.through_mid = Some(newest.clone());

    freeze(&f, &owner, false, "").await;
    call(&f, &owner, TRANSLATE, params(&request), "")
        .await
        .unwrap();
    let artifacts = f.runner.test_move_artifacts(reference);
    let read = |name: &str| std::fs::read_to_string(artifacts[name].as_str().unwrap()).unwrap();
    let list = read("move_list");
    // A sample for the provider that reads such lists.
    if let Some(folder) = std::env::var_os("THALAMUS_MOVE_LIST_OUTPUT") {
        std::fs::write(Path::new(&folder).join("left-behind.json"), &list).unwrap();
    }
    let list: Value = serde_json::from_str(&list).unwrap();
    let rows: Vec<_> = list["messages"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| json!([row["source_entry"], row["source_mid"], row["entry"]]))
        .collect();
    assert_eq!(rows.len(), 5, "{list}");
    assert_eq!(
        rows[1..],
        [
            json!([2, before, 2]),
            json!([3, cut, null]),
            json!([4, resumed, null]),
            json!([5, newest, 3]),
        ]
    );
    let journal = read("file");
    assert!(!journal.contains("HALF-AN-ANSWER") && !journal.contains("RESUME-PROMPT"));
    call(&f, &owner, ABORT, json!({}), "").await.unwrap();
}

async fn translate_forward_runner_send(merge: bool) -> (Value, String, String) {
    let (f, owner, request) = app_opencode_with_runner_send(merge).await;
    freeze(&f, &owner, false, "").await;
    let reply = call(&f, &owner, TRANSLATE, params(&request), "")
        .await
        .unwrap();
    let artifacts = f.runner.test_move_artifacts(&request.session_ref);
    let list: Value =
        serde_json::from_slice(&std::fs::read(artifacts["move_list"].as_str().unwrap()).unwrap())
            .unwrap();
    let journal = std::fs::read_to_string(artifacts["file"].as_str().unwrap()).unwrap();
    call(&f, &owner, ABORT, json!({}), "").await.unwrap();
    assert_eq!(
        reply["list"]["messages"],
        list["messages"].as_array().unwrap().len()
    );
    (list, journal, request.through_mid.unwrap())
}

#[tokio::test]
async fn app_harness_move_forward_sends_a_runner_only_entry_as_added() {
    let (list, journal, newest) = translate_forward_runner_send(false).await;
    let rows = list["messages"].as_array().unwrap();
    assert_eq!(rows.len(), 4);
    assert_eq!(rows[0]["source_entry"], 1);
    assert_eq!(rows[1]["source_entry"], 2);
    assert_eq!(
        rows[2],
        json!({
            "mid":rows[2]["mid"],"source_entry":null,"entry":3,"added":true
        })
    );
    assert!(rows[2]["mid"].is_string());
    assert_eq!(rows[3]["source_entry"], 3);
    assert_eq!(rows[3]["source_mid"], newest);
    assert!(journal.contains("Delivered on a model request"));
}

#[tokio::test]
async fn app_harness_move_forward_omits_a_merged_runner_send_from_the_list() {
    let (list, journal, newest) = translate_forward_runner_send(true).await;
    let rows = list["messages"].as_array().unwrap();
    assert_eq!(rows.len(), 4);
    assert_eq!(rows[2]["source_mid"], "m_next_user");
    assert_eq!(rows[2]["source_entry"], 3);
    assert_eq!(rows[2]["entry"], 3);
    assert_eq!(rows[3]["source_mid"], newest);
    assert_eq!(rows[3]["source_entry"], 4);
    assert_eq!(rows[3]["entry"], 4);
    assert!(lines(journal.as_bytes()).iter().any(|row| {
        row["message"]["content"].as_array().is_some_and(|content| {
            content
                .iter()
                .any(|block| block["text"] == "Another question")
                && content
                    .iter()
                    .any(|block| block["text"] == "Delivered on a model request")
        })
    }));
}

#[tokio::test]
async fn app_harness_move_broca_tag_floor_for_moved_in_opencode() {
    let (f, owner, mut request) = app_source(false).await;
    let reference = &request.session_ref;
    let checkpoint = 40_818;
    let compaction = f.runner.compaction().unwrap();
    let store = compaction.sessions.store_for_test();
    let mut loaded = store.load_to_change(reference).unwrap();
    Arc::make_mut(&mut loaded.views).moved = Some(Moved {
        through: "previous-harness-cut".into(),
        checkpoint,
    });
    store.save(reference, &mut loaded).unwrap();
    seed_broca_source_numbers(&f, reference, checkpoint);

    request.to = broca::HARNESS.into();
    request.session_name = None;
    freeze(&f, &owner, false, "").await;
    let reply = call(&f, &owner, TRANSLATE, params(&request), "")
        .await
        .unwrap();
    call(&f, &owner, ABORT, json!({}), "").await.unwrap();
    assert_eq!(reply["tag_floor"], checkpoint);
}

#[tokio::test]
async fn app_harness_move_broca_tag_floor_without_numbered_parts() {
    let (f, owner, mut request) = app_source(false).await;
    let reference = &request.session_ref;
    f.runner
        .store
        .write(reference, |tx| tx.alter_message_numbers(None))
        .unwrap();
    f.runner
        .compaction()
        .unwrap()
        .sessions
        .store_for_test()
        .record_numbers(
            reference,
            f.runner.now(),
            &[(31, "undone".into(), "p".into())],
        )
        .unwrap();

    request.to = broca::HARNESS.into();
    request.session_name = None;
    freeze(&f, &owner, false, "").await;
    let reply = call(&f, &owner, TRANSLATE, params(&request), "")
        .await
        .unwrap();
    call(&f, &owner, ABORT, json!({}), "").await.unwrap();
    assert_eq!(reply["tag_floor"], 31);
}

async fn app_parked_claude(with_runner_send: bool) -> (Fixture, Binding, Translate, [String; 2]) {
    use crate::runner::store::{
        entries::{EntryInput, SourceCheckpoint},
        harness_content::ContentLocator,
    };

    let (f, mut owner, mut request) = source_in(Direction::ToOpenCode, false).await;
    f.runner.set_harness_move_root(f._dir.path().to_path_buf());
    let mut session = f.runner.session(&request.session_ref).unwrap().unwrap();
    let name = Uuid::nil().to_string();
    owner.identity = subc_protocol::BindIdentity::new(CLAUDE_CODE, &name);
    request.session_ref = owner.session_ref().unwrap();
    let reference = &request.session_ref;
    let file = f._dir.path().join("source.jsonl");
    let (_, journal) = map(&[
        user("Question"),
        assistant("anthropic", json!([{"type":"text","text":"Answer"}])),
    ]);
    std::fs::write(&file, journal).unwrap();
    let mut journal = Journal::new(&file);
    journal.refresh().unwrap();
    let mids: Vec<_> = journal
        .entries(true)
        .unwrap()
        .into_iter()
        .map(|row| row.mid)
        .collect();
    let [first, last] = mids.as_slice() else {
        panic!("expected a user and an assistant message, got {mids:?}");
    };
    let rows = journal.transcript_rows(true, &[first, last]).unwrap();
    session.harness = CLAUDE_CODE.into();
    session.session = name.clone();
    session.key = reference.clone();
    session.host = None;
    session.parked = true;
    session.content = Some(ContentLocator::ClaudeCode {
        file,
        session: name,
    });
    f.runner
        .store
        .write(reference, |tx| {
            tx.put_session(&session, f.runner.now())?;
            for (mid, role) in [(first, "user"), (last, "assistant")] {
                if role == "assistant" && with_runner_send {
                    append_runner_send(
                        tx,
                        &session.lineage,
                        crate::compaction::ANTHROPIC_SERIALIZER_PROFILE,
                        &runner_send_mid(),
                        f.runner.now(),
                    )?;
                }
                tx.append_entries_as(
                    crate::compaction::ANTHROPIC_SERIALIZER_PROFILE,
                    &session.lineage,
                    &[EntryInput {
                        mid,
                        raw: &rows[mid].to_string(),
                        written_at: 1,
                        role,
                        parent_mid: None,
                        origin: "host",
                        host_semantic_digest: "",
                        entry_digest: "",
                        run_id: None,
                        delivered_as: None,
                        anchor_mid: None,
                        tag_rendered: false,
                    }],
                    SourceCheckpoint::default(),
                )?;
            }
            Ok(())
        })
        .unwrap();
    request.session_name = None;
    request.through_mid = Some(last.clone());
    (f, owner, request, [first.clone(), last.clone()])
}

#[tokio::test]
async fn app_harness_move_broca_tag_floor_for_claude() {
    let (f, owner, mut request, _) = app_parked_claude(false).await;
    seed_broca_source_numbers(&f, &request.session_ref, 56);
    request.to = broca::HARNESS.into();
    freeze(&f, &owner, false, "").await;
    let reply = call(&f, &owner, TRANSLATE, params(&request), "")
        .await
        .unwrap();
    call(&f, &owner, ABORT, json!({}), "").await.unwrap();
    assert_eq!(reply["tag_floor"], 56);
}

#[tokio::test]
async fn app_harness_move_reverse_omits_a_dropped_runner_send_from_the_list() {
    let (f, _, mut request, [first, newest]) = app_parked_claude(true).await;
    request.to = Direction::ToOpenCode.target().into();
    request.dry_run = true;
    let reply = f.runner.translate(request).await.unwrap();
    let list: Value =
        serde_json::from_slice(&std::fs::read(reply["move_list"].as_str().unwrap()).unwrap())
            .unwrap();
    let rows = list["messages"].as_array().unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0]["source_mid"], first);
    assert_eq!(rows[0]["source_entry"], 1);
    assert_eq!(rows[1]["source_mid"], newest);
    assert_eq!(rows[1]["source_entry"], 2);
    assert_eq!(rows[1]["entry"], 2);
}

#[tokio::test]
async fn app_harness_move_broca_omits_claude_runner_send_from_map_and_export() {
    let (f, owner, mut request, [first, newest]) = app_parked_claude(true).await;
    request.to = broca::HARNESS.into();
    freeze(&f, &owner, false, "").await;
    let reply = call(&f, &owner, TRANSLATE, params(&request), "")
        .await
        .unwrap();
    let native: Value =
        serde_json::from_slice(&std::fs::read(reply["source"]["path"].as_str().unwrap()).unwrap())
            .unwrap();
    let map: Value = serde_json::from_slice(
        &std::fs::read(reply["source_map"]["path"].as_str().unwrap()).unwrap(),
    )
    .unwrap();
    call(&f, &owner, ABORT, json!({}), "").await.unwrap();
    let messages = native["messages"].as_array().unwrap();
    assert_eq!(messages.len(), 2, "no placeholder for the runner-only row");
    assert_eq!(
        map["rows"],
        json!([
            {"id":messages[0]["id"], "source_mid":first, "source_entry":1},
            {"id":messages[1]["id"], "source_mid":newest, "source_entry":2}
        ])
    );
}

fn record_broca_file(name: &str, bytes: &[u8]) {
    if let Some(dir) = std::env::var_os("THALAMUS_SWITCH_OPS_SAMPLES") {
        let dir = PathBuf::from(dir);
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join(name), bytes).unwrap();
    }
}

#[tokio::test]
async fn app_harness_move_broca_release_retires_the_source_and_removes_the_files() {
    let (f, owner, mut request) = app_source(false).await;
    request.to = broca::HARNESS.into();
    request.session_name = None;
    freeze(&f, &owner, false, "").await;
    let reply = call(&f, &owner, TRANSLATE, params(&request), "")
        .await
        .unwrap();
    let export = Path::new(reply["source"]["path"].as_str().unwrap());
    let map = Path::new(reply["source_map"]["path"].as_str().unwrap());
    f.host
        .retirement_reader_ready
        .store(false, Ordering::SeqCst);
    let release = f.call(&owner, "session.release", json!({})).await.unwrap();
    assert_eq!(release["state"], "pending");
    assert!(export.exists() && map.exists());
    let abort = call(&f, &owner, ABORT, json!({}), "broca-abort-released")
        .await
        .unwrap_err();
    assert_eq!(abort.code, "harness_move_committed");

    f.host.retirement_reader_ready.store(true, Ordering::SeqCst);
    let release = f.call(&owner, "session.release", json!({})).await.unwrap();
    assert_eq!(release["state"], "deleted");
    assert!(!export.exists() && !map.exists());
    assert!(f.runner.store.cuts.gate.check(&request.session_ref).is_ok());
    assert!(f.runner.check_move_intake(&request.session_ref).is_ok());
}

#[tokio::test]
async fn app_harness_move_broca_source_map_matches_fold_and_drop_sample() {
    let (f, _, request) = app_source(false).await;
    let mut source = f.runner.session(&request.session_ref).unwrap().unwrap();
    source.harness = "claude-code".into();
    source.session = "synthetic-old-session".into();
    let mut export = Vec::new();
    let mut transcript = reverse::Transcript::new(
        &mut export,
        "claude-code:synthetic-old-session",
        Uuid::nil(),
        &source,
        &request.model,
        MoveList::new(40, spool::Spool::memory()),
        hosts(),
    )
    .unwrap()
    .for_broca();
    // The sample's first assistant carries a folded tool result. The indexed
    // row after the result has no conversation content of its own.
    let fixture = [
        ("old_msg_u1", json!({"role":"user","content":"Look."})),
        (
            "old_msg_a1",
            json!({"role":"assistant","content":[
                {"type":"text","text":"Reading the file."},
                {"type":"tool_use","id":"call_1","name":"read","input":{"path":"a"}}
            ]}),
        ),
        (
            "old_folded",
            json!({"role":"user","content":[
                {"type":"tool_result","tool_use_id":"call_1","content":"contents"}
            ]}),
        ),
        (
            "old_msg_idle",
            json!({"role":"system","content":"no conversation"}),
        ),
        ("old_msg_a2", json!({"role":"assistant","content":"Done."})),
    ];
    for (sequence, (mid, message)) in fixture.into_iter().enumerate() {
        transcript
            .push(
                mapping::Source {
                    mid: mid.into(),
                    ordinal: Some(sequence as u64 + 1),
                },
                Some(&json!({"type":"message","message":message})),
            )
            .unwrap();
    }
    let translated = transcript.finish(None).unwrap();
    let identity = json!({"harness":"claude-code","session":"synthetic-old-session"});
    let mut map = Vec::new();
    translated
        .list
        .messages
        .write_source_map(&mut map, &identity, false, false)
        .unwrap();
    let exported: Value = serde_json::from_slice(&export).unwrap();
    let mapped: Value = serde_json::from_slice(&map).unwrap();
    // Model Runner reads exactly OpenCode 2's own export answer: `info` and `messages`.
    assert_eq!(
        exported.as_object().unwrap().keys().collect::<Vec<_>>(),
        ["info", "messages"]
    );
    let messages = exported["messages"].as_array().unwrap();
    assert_eq!(
        messages
            .iter()
            .map(|message| message["type"].as_str().unwrap())
            .collect::<Vec<_>>(),
        ["user", "assistant", "idle", "assistant"]
    );
    assert_eq!(
        messages[1]["content"][1]["state"],
        json!({"status":"completed", "input":{"path":"a"},"content":[{"text":"contents","type":"text"}]})
    );
    assert_eq!(
        messages[2]["id"],
        format!("msg_move_dropped_{:x}", Sha256::digest(b"old_msg_idle"))
    );
    assert_eq!(
        mapped,
        json!({"source":identity,"rows":[
            {"id":messages[0]["id"], "source_entry":1, "source_mid":"old_msg_u1"},
            {"id":messages[1]["id"], "source_entry":2, "source_mid":"old_msg_a1"},
            {"id":null, "merged_into":messages[1]["id"], "source_entry":3, "source_mid":"old_folded"},
            {"id":messages[2]["id"], "source_entry":4, "source_mid":"old_msg_idle"},
            {"id":messages[3]["id"], "source_entry":5, "source_mid":"old_msg_a2"}
        ]})
    );
    record_broca_file("fold-and-drop-opencode2-export.json", &export);
    record_broca_file("fold-and-drop-source-map.json", &map);
}

#[tokio::test]
async fn app_harness_move_broca_preserves_a_user_turn_that_failed_before_the_reply() {
    thalamus_harness_runner::test_seams::switch_on();
    // The stand-in cannot serve the compaction hook on a second real send.
    // Attach the move provider only once both turns have drained.
    let direction = Direction::ToClaude;
    let f = crate::runner::stand_in::fixture_for_harness_move(
        direction.source().unwrap(),
        direction.target(),
    );
    let (f, owner, mut request) = source_with_fixture(direction, false, f, false).await;
    f.runner.set_harness_move_root(f._dir.path().to_path_buf());
    let reference = &request.session_ref;
    let sent = f
        .call(&owner, "session.send", send("Unanswered", "second"))
        .await
        .unwrap();
    f.handover_finished(reference).await;
    f.observe(reference).await;
    let session = f.runner.session(reference).unwrap().unwrap();
    let mid = f
        .runner
        .store
        .read(reference, |tx| tx.entry_catalog(&session.lineage))
        .unwrap()
        .last_mid
        .unwrap();
    assert_ne!(Some(&mid), request.through_mid.as_ref());
    request.through_mid = Some(mid.clone());
    request.to = broca::HARNESS.into();
    request.session_name = None;
    freeze(&f, &owner, true, "").await;
    assert_eq!(
        call(&f, &owner, TRANSLATE, params(&request), "")
            .await
            .unwrap_err()
            .code,
        "session_busy"
    );

    // The host stored the prompt, then failed before writing any reply.
    crate::opencode2::driver::hold_up_run(&f.runner, reference);
    f.host.stop_turn(&f.host.only());
    let status = f
        .call(&owner, "run.status", json!({"run_id":sent["run_id"]}))
        .await
        .unwrap();
    assert_eq!(status["state"], "error", "{status}");
    let mut source = f.runner.session(reference).unwrap().unwrap();
    source.compaction = Some(fake_compaction());
    f.runner
        .store
        .write(reference, |tx| tx.put_session(&source, f.runner.now()))
        .unwrap();
    freeze(&f, &owner, false, "").await;
    let answer = call(&f, &owner, TRANSLATE, params(&request), "")
        .await
        .unwrap();
    let read = |key: &str| std::fs::read(answer[key]["path"].as_str().unwrap()).unwrap();
    let raw = read("source");
    let map = read("source_map");
    let native: Value = serde_json::from_slice(&raw).unwrap();
    let mapped: Value = serde_json::from_slice(&map).unwrap();
    let rows = native["messages"].as_array().unwrap();
    assert_eq!(rows.len(), 3);
    assert_eq!(rows[2]["id"], mid);
    assert_eq!(rows[2]["type"], "user");
    assert_eq!(rows[2]["text"], "Unanswered");
    assert_eq!(mapped["rows"].as_array().unwrap().len(), 3);
    assert_eq!(
        mapped["rows"][2],
        json!({"source_entry":3,"id":mid,"source_mid":mid})
    );
    assert_eq!(
        call(&f, &owner, TRANSLATE, params(&request), "")
            .await
            .unwrap(),
        answer
    );
    record_broca_file("settled-user-opencode2-export.json", &raw);
    record_broca_file("settled-user-source-map.json", &map);
    assert_eq!(
        call(&f, &owner, ABORT, json!({}), "").await.unwrap(),
        json!({"aborted":true})
    );
}

#[tokio::test]
async fn app_harness_move_broca_refuses_an_unattributed_user_tail_without_releasing_the_hold() {
    let (f, owner, mut request) = app_source(false).await;
    f.host.push(
        json!({"id":"m_next_user","type":"user","time":{"created":1000},"text":"Unanswered"}),
    );
    f.observe(&request.session_ref).await;
    request.through_mid = Some("m_next_user".into());
    request.to = broca::HARNESS.into();
    request.session_name = None;
    freeze(&f, &owner, false, "").await;
    let refusal = call(
        &f,
        &owner,
        TRANSLATE,
        params(&request),
        "broca-not-standalone",
    )
    .await
    .unwrap_err();
    assert_eq!(refusal.code, "harness_move_newest_not_standalone");
    assert!(f.runner.store.cuts.gate.check(&request.session_ref).is_ok());
    assert!(f.runner.check_move_intake(&request.session_ref).is_err());
    assert_eq!(
        call(&f, &owner, ABORT, json!({}), "").await.unwrap(),
        json!({"aborted":true})
    );
}

#[tokio::test]
async fn app_harness_move_list_and_first_view_survive_restart() {
    let (mut f, owner, request) = app_source(false).await;
    let mc = caller(&owner, MC);
    let translate = params(&request);
    record_refusal(
        "harness_move_not_frozen",
        &call(
            &f,
            &owner,
            TRANSLATE,
            translate.clone(),
            "translate-not-frozen",
        )
        .await
        .unwrap_err(),
    );
    freeze(&f, &owner, false, "").await;
    let answer = call(&f, &owner, TRANSLATE, translate.clone(), "translate")
        .await
        .unwrap();
    assert_eq!(
        answer["session_id_new"],
        request.session_name.as_deref().unwrap()
    );
    assert!(answer.get("file").is_none());
    let (intent, phase, ready) = f
        .runner
        .store
        .read(&request.session_ref, |tx| {
            state::at_source(tx.tx, &request.session_ref)
        })
        .unwrap()
        .unwrap();
    assert!(matches!(phase, Phase::Pending));
    let ready = ready.unwrap();
    let files = Files::new(f._dir.path(), &intent, hosts());
    let original = std::fs::read(&files.list).unwrap();

    restart(&mut f);
    reject_repeat_writes(&f);
    assert_eq!(
        call(&f, &owner, TRANSLATE, translate.clone(), "translate-repeat")
            .await
            .unwrap(),
        answer
    );
    allow_move_updates(&f);
    let mut conflicting = translate;
    conflicting["through_mid"] = json!("stale-mid");
    record_refusal(
        "session_moving",
        &call(&f, &owner, TRANSLATE, conflicting, "translate-other-move")
            .await
            .unwrap_err(),
    );

    let list_id = &answer["list"]["id"];
    let first = json!({"list_id": list_id, "offset": 0, "limit": 73});
    assert_eq!(
        call(&f, &owner, LIST_PAGE, first.clone(), "list-forbidden")
            .await
            .unwrap_err()
            .code,
        "compaction_not_permitted"
    );
    let mut wrong_chat = mc.clone();
    wrong_chat.identity.session = "other-chat".into();
    assert_eq!(
        call(&f, &wrong_chat, LIST_PAGE, first.clone(), "")
            .await
            .unwrap_err()
            .code,
        "compaction_not_permitted"
    );
    let mut direct = mc.clone();
    direct.principal = Some(Principal::Direct);
    assert_eq!(
        call(&f, &direct, LIST_PAGE, first.clone(), "")
            .await
            .unwrap_err()
            .code,
        "compaction_not_permitted"
    );
    let page = call(&f, &mc, LIST_PAGE, first.clone(), "list-page")
        .await
        .unwrap();
    // The new chat, which waits for its first view, answers with the same page.
    let mut new_chat = mc.clone();
    new_chat.identity.session = answer["session_id_new"].as_str().unwrap().into();
    new_chat.identity.harness = CLAUDE_CODE.into();
    assert_eq!(new_chat.session_ref().unwrap(), intent.destination);
    assert_eq!(
        page,
        call(&f, &new_chat, LIST_PAGE, first.clone(), "")
            .await
            .unwrap()
    );
    assert_eq!(page, call(&f, &mc, LIST_PAGE, first, "").await.unwrap());
    assert_eq!(page["offset"], 0);
    assert_eq!(page["list_id"], *list_id);
    let mut downloaded = STANDARD
        .decode(page["data_base64"].as_str().unwrap())
        .unwrap();
    let mut next = page["next_offset"].as_u64();
    while let Some(offset) = next {
        let page = call(
            &f,
            &mc,
            LIST_PAGE,
            json!({"list_id": list_id, "offset": offset, "limit": 73}),
            "",
        )
        .await
        .unwrap();
        assert_eq!(page["offset"], offset);
        downloaded.extend(
            STANDARD
                .decode(page["data_base64"].as_str().unwrap())
                .unwrap(),
        );
        next = page["next_offset"].as_u64();
    }
    assert_eq!(downloaded, original);
    let remainder = call(
        &f,
        &mc,
        LIST_PAGE,
        json!({"list_id": list_id, "offset": 73, "limit": 1048576}),
        "list-page-last",
    )
    .await
    .unwrap();
    assert_eq!(
        STANDARD
            .decode(remainder["data_base64"].as_str().unwrap())
            .unwrap(),
        downloaded[73..]
    );
    assert!(remainder["next_offset"].is_null());
    assert_eq!(answer["list"]["bytes"], downloaded.len());
    assert_eq!(
        answer["list"]["sha256"],
        format!("{:x}", Sha256::digest(&downloaded))
    );
    let list: Value = serde_json::from_slice(&downloaded).unwrap();
    assert_eq!(
        answer["list"]["messages"],
        list["messages"].as_array().unwrap().len()
    );
    let invalid = json!({"list_id": list_id, "offset": 0, "limit": 0});
    assert_eq!(
        call(&f, &mc, LIST_PAGE, invalid, "list-invalid-limit")
            .await
            .unwrap_err()
            .code,
        "invalid_params"
    );
    let invalid = json!({"list_id": list_id, "offset": downloaded.len() + 1, "limit": 5});
    assert_eq!(
        call(&f, &mc, LIST_PAGE, invalid, "list-invalid-offset")
            .await
            .unwrap_err()
            .code,
        "invalid_params"
    );
    let missing = json!({"list_id": "missing", "offset": 0, "limit": 5});
    assert_eq!(
        call(&f, &mc, LIST_PAGE, missing, "list-gone")
            .await
            .unwrap_err()
            .code,
        "harness_move_list_gone"
    );

    let destination_name = answer["session_id_new"].as_str().unwrap();
    let mut destination = owner.clone();
    destination.identity = subc_protocol::BindIdentity::new(claude_code::HARNESS, destination_name);
    let stamp = destination.stamp.as_mut().unwrap();
    stamp.kind = subc_protocol::scope::ScopeKind::Head;
    stamp.owner_authorized = true;
    stamp.attributes.agent_id = Some(intent.agent.clone());
    stamp.project_id.clone_from(&intent.project);
    let mut plan = crate::runner::tests_opencode2_real::plan(&["prefrontal-core"]);
    plan["compaction_item"] = json!({"provider": MC, "preset": "head"});
    let start = json!({"plan":plan, "send_id":"app-destination-start", "model":request.model});
    let pending = Box::pin(f.call(&destination, "harness.host_start", start.clone()))
        .await
        .unwrap_err();
    assert_eq!(pending.code, "session_moving");
    assert!(pending.message.contains("Try again"));
    record_sample(
        "start-before-view",
        json!({"method":"harness.host_start", "params": start}),
        json!(pending),
    );
    assert!(f
        .store
        .with_read(|tx| state::admission(
            tx,
            claude_code::HARNESS,
            destination_name,
            &intent.destination
        ))
        .unwrap()
        .unwrap()
        .1
        .is_none());

    let install = test_moved_view_receipt(
        answer["session_id_new"].as_str().unwrap(),
        &ready.cut,
        ready.tag_floor,
    );
    let mut below_floor = install.clone();
    below_floor["tag_checkpoint"] = json!(ready.tag_floor - 1);
    assert_eq!(
        call(&f, &owner, INSTALL_VIEW, below_floor, "")
            .await
            .unwrap_err()
            .code,
        "harness_move_install_view_defect"
    );
    let mut bad = install.clone();
    bad["view"]["checksum"] = json!("invalid");
    assert_eq!(
        call(&f, &owner, INSTALL_VIEW, bad, "install-view-defect")
            .await
            .unwrap_err()
            .code,
        "harness_move_install_view_defect"
    );
    let installed = json!({"installed": true});
    assert_eq!(
        call(&f, &owner, INSTALL_VIEW, install.clone(), "install-view")
            .await
            .unwrap(),
        installed
    );
    assert!(f
        .store
        .with_read(|tx| state::admission(
            tx,
            claude_code::HARNESS,
            destination_name,
            &intent.destination
        ))
        .unwrap()
        .unwrap()
        .1
        .is_some());
    restart(&mut f);
    reject_repeat_writes(&f);
    assert_eq!(
        call(
            &f,
            &owner,
            INSTALL_VIEW,
            install.clone(),
            "install-view-repeat"
        )
        .await
        .unwrap(),
        installed
    );
    allow_move_updates(&f);
    let mut other = install;
    other["tag_checkpoint"] = json!(other["tag_checkpoint"].as_u64().unwrap() + 1);
    assert_eq!(
        call(&f, &owner, INSTALL_VIEW, other, "install-view-conflict")
            .await
            .unwrap_err()
            .code,
        "harness_move_install_view_defect"
    );
    assert_eq!(
        call(&f, &owner, ABORT, json!({}), "abort-after-install")
            .await
            .unwrap_err()
            .code,
        "harness_move_past_no_return"
    );

    let mut admitted = f.runner.session(&request.session_ref).unwrap().unwrap();
    admitted.harness = Direction::ToClaude.target().into();
    admitted.session = intent.route_name();
    admitted.lineage = format!("lin_move_{}", intent.id.simple());
    f.runner
        .store
        .write(&intent.destination, |tx| {
            tx.put_session(&admitted, f.runner.now())?;
            assert!(runner_snapshot::take_pending(tx.tx, &intent.destination).unwrap());
            state::commit(tx.tx, &intent)
        })
        .unwrap();
    let waiting = f
        .runner
        .compaction()
        .unwrap()
        .sessions
        .views(&intent.destination)
        .unwrap()
        .waiting_moved_view
        .clone()
        .unwrap();
    assert_eq!(
        crate::neutral::views::cut_through(&waiting.view),
        Some(&ready.cut)
    );
    let consumed = json!({"list_id": list_id, "offset": 0, "limit": 80});
    // Once it has started, neither chat has the list any more.
    assert_eq!(
        call(&f, &new_chat, LIST_PAGE, consumed.clone(), "")
            .await
            .unwrap_err()
            .code,
        "harness_move_list_gone"
    );
    assert_eq!(
        call(&f, &mc, LIST_PAGE, consumed, "list-consumed")
            .await
            .unwrap_err()
            .code,
        "harness_move_list_gone"
    );
}

#[tokio::test]
async fn app_harness_move_abort_cleans_pending_import_and_lifts_hold() {
    let (mut f, owner, request) = app_source(false).await;
    assert_eq!(
        call(&f, &owner, ABORT, json!({}), "abort-noop")
            .await
            .unwrap(),
        json!({"aborted": false})
    );
    freeze(&f, &owner, false, "").await;
    assert_eq!(
        call(&f, &owner, ABORT, json!({}), "abort-hold-only")
            .await
            .unwrap(),
        json!({"aborted": true})
    );
    f.runner.check_move_intake(&request.session_ref).unwrap();
    freeze(&f, &owner, false, "").await;
    let answer = call(&f, &owner, TRANSLATE, params(&request), "")
        .await
        .unwrap();
    let artifacts = f.runner.test_move_artifacts(&request.session_ref);
    let list = PathBuf::from(artifacts["move_list"].as_str().unwrap());
    let journal = PathBuf::from(artifacts["file"].as_str().unwrap());
    assert!(list.exists() && journal.exists());
    restart(&mut f);
    assert_eq!(
        call(&f, &owner, ABORT, json!({}), "abort-pending")
            .await
            .unwrap(),
        json!({"aborted": true})
    );
    assert!(!list.exists() && !journal.exists());
    let destination = answer["session_ref_new"].as_str().unwrap();
    assert!(!f
        .store
        .with_read(|tx| tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM harness_runner_pending_import WHERE session_ref=?1)",
            [destination],
            |row| row.get::<_, bool>(0)
        ))
        .unwrap());
    let mc = caller(&owner, MC);
    let page = json!({"list_id": answer["list"]["id"], "offset": 0, "limit": 257});
    assert_eq!(
        call(&f, &mc, LIST_PAGE, page, "list-aborted")
            .await
            .unwrap_err()
            .code,
        "harness_move_list_gone"
    );
    assert_eq!(
        call(&f, &owner, ABORT, json!({}), "abort-repeat")
            .await
            .unwrap(),
        json!({"aborted": false})
    );
    f.call(&owner, "session.send", send("After abort", "after-abort"))
        .await
        .unwrap();
}

#[tokio::test]
async fn app_harness_move_translate_refusals_keep_the_hold_unchanged() {
    let (f, owner, request) = app_source(false).await;
    freeze(&f, &owner, false, "").await;
    let hold = f
        .store
        .with_read(|tx| state::hold_at_source(tx, &request.session_ref))
        .unwrap();
    assert!(hold.is_some());
    for (field, value, code, sample) in [
        (
            "through_mid",
            json!("stale-mid"),
            "harness_move_newer_message",
            "translate-newer-message",
        ),
        (
            "to",
            json!("pi"),
            "harness_move_not_supported",
            "translate-not-supported",
        ),
        (
            "to",
            json!("opencode2"),
            "invalid_params",
            "translate-opencode-with-session-name",
        ),
        (
            "session_name",
            json!("../invalid"),
            "invalid_params",
            "translate-invalid-session-name",
        ),
        (
            "session_name",
            Value::Null,
            "invalid_params",
            "translate-no-session-name",
        ),
    ] {
        let mut candidate = params(&request);
        candidate[field] = value;
        assert_eq!(
            call(&f, &owner, TRANSLATE, candidate, sample)
                .await
                .unwrap_err()
                .code,
            code
        );
    }
    let mut existing = f.runner.session(&request.session_ref).unwrap().unwrap();
    existing.harness = Direction::ToClaude.target().into();
    existing.session = request.session_name.clone().unwrap();
    let destination = route_session_ref(&existing.harness, &existing.session);
    f.runner
        .store
        .write(&destination, |tx| tx.put_session(&existing, f.runner.now()))
        .unwrap();
    assert_eq!(
        call(
            &f,
            &owner,
            TRANSLATE,
            params(&request),
            "translate-destination-not-fresh"
        )
        .await
        .unwrap_err()
        .code,
        "harness_move_destination_not_fresh"
    );
    assert_eq!(
        f.store
            .with_read(|tx| state::hold_at_source(tx, &request.session_ref))
            .unwrap(),
        hold
    );
    assert!(f
        .store
        .with_read(|tx| state::at_source(tx, &request.session_ref))
        .unwrap()
        .is_none());
    assert_eq!(
        f.runner
            .check_move_intake(&request.session_ref)
            .unwrap_err()
            .code,
        "session_moving"
    );
}

/// Every model that Claude Code runs can be the target, also one that a company gateway serves
/// under the gateway's own name.
#[tokio::test]
async fn app_harness_move_takes_the_newest_models_and_those_of_a_company_gateway() {
    let (f, owner, request) = app_source(false).await;
    f.runner.serves.1.replace(std::collections::BTreeMap::from([
        ("company-claude".to_owned(), "anthropic".to_owned()),
        ("company-other".to_owned(), "openai".to_owned()),
    ]));
    for (provider, model, taken) in [
        ("anthropic", "claude-fable-5-2", true),
        ("anthropic", "claude-mythos-5-2", true),
        ("company-claude", "claude-haiku-5-5", true),
        ("company-claude", "claude-fable-5-2", true),
        ("company-other", "claude-haiku-5-5", false),
        ("anthropic", "claude-nobody-knows", false),
    ] {
        freeze(&f, &owner, false, "").await;
        let mut asked = params(&request);
        asked["model"]["provider"] = json!(provider);
        asked["model"]["model"] = json!(model);
        let answer = call(&f, &owner, TRANSLATE, asked, "").await;
        match answer {
            Ok(answer) => assert!(
                taken && answer["list"]["id"].is_string(),
                "{provider}/{model}"
            ),
            Err(refusal) => {
                assert!(!taken, "{provider}/{model}: {refusal:?}");
                assert_eq!(refusal.code, "invalid_params");
                assert_eq!(refusal.detail, Some(json!({"field": "model"})));
            }
        }
        call(&f, &owner, ABORT, json!({}), "").await.unwrap();
    }
}

#[tokio::test]
async fn app_harness_move_refuses_unmovable_tail_without_reopening_source() {
    for (row, code, sample) in [
        (
            assistant("anthropic", json!([tool()])),
            "harness_move_newest_has_tools",
            "translate-newest-has-tools",
        ),
        (
            user("A source message with no assistant answer"),
            "harness_move_newest_not_standalone",
            "translate-newest-not-standalone",
        ),
    ] {
        let (f, owner, mut request) = app_source(false).await;
        let row_id = "msg_unmovable_tail";
        let mut row = row;
        row["id"] = json!(row_id);
        f.host.push(row);
        f.observe(&request.session_ref).await;
        request.through_mid = Some(row_id.into());
        freeze(&f, &owner, false, "").await;
        let before = f
            .store
            .with_read(|tx| state::hold_at_source(tx, &request.session_ref))
            .unwrap();
        assert_eq!(
            call(&f, &owner, TRANSLATE, params(&request), sample)
                .await
                .unwrap_err()
                .code,
            code
        );
        assert_eq!(
            f.store
                .with_read(|tx| state::hold_at_source(tx, &request.session_ref))
                .unwrap(),
            before
        );
        assert!(f
            .store
            .with_read(|tx| state::at_source(tx, &request.session_ref))
            .unwrap()
            .is_none());
        assert_eq!(
            f.runner
                .check_move_intake(&request.session_ref)
                .unwrap_err()
                .code,
            "session_moving"
        );
    }
}

/// Agent Coordination opens routes for flows and runs as well. Such a route acts for the flow,
/// and it neither freezes a chat nor cancels its move.
#[tokio::test]
async fn a_route_that_a_flow_or_run_carries_moves_no_chat() {
    let (f, owner, _request) = app_source(false).await;
    for (flow_id, run_id) in [(Some("flow-1"), None), (None, Some("run-1"))] {
        let mut carried = owner.clone();
        let attributes = &mut carried.stamp.as_mut().unwrap().attributes;
        attributes.flow_id = flow_id.map(str::to_owned);
        attributes.run_id = run_id.map(str::to_owned);
        for method in [FREEZE, ABORT, TRANSLATE] {
            let refused = call(&f, &carried, method, json!({}), "").await.unwrap_err();
            assert_eq!(refused.code, "harness_move_not_permitted", "{method}");
        }
    }
    freeze(&f, &owner, false, "").await;
}
