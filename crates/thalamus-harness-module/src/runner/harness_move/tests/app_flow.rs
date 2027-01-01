use super::*;
use crate::runner::harness_move::state;
use crate::runner::harness_move::Direction;
use crate::runner::host::CLAUDE_CODE;
use crate::runner::Refusal;
use serde_json::json;
use serde_json::Value;
use std::path::PathBuf;
use subc_protocol::Principal;

#[path = "app_flow/reply_method.rs"]
mod reply_method;
#[path = "app_flow/status.rs"]
mod status;

const MC: &str = "magic-context";

async fn app_source(active: bool) -> (Fixture, Binding, MoveFixture) {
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

async fn freeze(f: &Fixture, owner: &Binding, busy: bool, sample: &str) -> Value {
    let blocker = f.runner.test_hold_move_source(owner).await.unwrap();
    assert_eq!(blocker.is_some(), busy, "{sample}: {blocker:?}");
    json!({"blocker": blocker})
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
    let (mut f, owner, mut request) = app_source(true).await;
    let reference = &request.session_ref;
    f.observe(reference).await;
    let mut before_freeze = send("Before the freeze", "before-freeze");
    before_freeze["delivery"] = json!(["idle_start"]);
    let queued = f.call(&owner, "session.send", before_freeze).await.unwrap();
    assert_eq!(queued["state"], "pending", "{queued}");
    freeze(&f, &owner, true, "freeze-busy").await;
    freeze(&f, &owner, true, "").await;
    let source = f.runner.session(reference).unwrap().unwrap();
    let newest = f
        .runner
        .store
        .read(reference, |tx| tx.entry_catalog(&source.lineage))
        .unwrap()
        .last_mid
        .unwrap();
    request.through_mid = Some(newest);
    record_refusal(
        "session_busy",
        &stage_sealed(&f.runner, Direction::ToClaude, &request)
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
    request.through_mid = Some(newest);
    stage_sealed(&f.runner, Direction::ToClaude, &request)
        .await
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

async fn app_opencode_with_runner_send(merge: bool) -> (Fixture, Binding, MoveFixture) {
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
    stage_sealed(&f.runner, Direction::ToClaude, &request)
        .await
        .unwrap();
    let artifacts = f.runner.test_move_artifacts(reference);
    let read = |name: &str| std::fs::read_to_string(artifacts[name].as_str().unwrap()).unwrap();
    let list: cortexkit_role_compaction::move_list::MoveList =
        serde_json::from_str(&read("move_list")).unwrap();
    let rows: Vec<_> = list
        .messages
        .iter()
        .flat_map(|row| row.source.iter().flatten())
        .map(|source| (source.ordinal, source.mid.as_str()))
        .collect();
    assert_eq!(rows.len(), 5);
    assert_eq!(
        rows[1..],
        [
            (2, before.as_str()),
            (3, cut.as_str()),
            (4, resumed.as_str()),
            (5, newest.as_str()),
        ]
    );
    for source in list
        .messages
        .iter()
        .flat_map(|row| row.source.iter().flatten())
    {
        if matches!(source.ordinal, 3 | 4) {
            assert!(source.parts.iter().all(|part| part.to.is_empty()));
        }
    }
    let journal = read("file");
    assert!(!journal.contains("HALF-AN-ANSWER") && !journal.contains("RESUME-PROMPT"));
    call(&f, &owner, ABORT, json!({}), "").await.unwrap();
}

async fn translate_forward_runner_send(merge: bool) -> (Value, String, String) {
    let (f, _, request) = app_opencode_with_runner_send(merge).await;
    let (mapped, bytes, _) = f
        .runner
        .test_translate(
            &request.session_ref,
            Direction::ToClaude,
            &request.model,
            None,
            hosts(),
            |_| {},
        )
        .await
        .unwrap();
    (
        json!(mapped.list),
        String::from_utf8(bytes).unwrap(),
        request.through_mid.unwrap(),
    )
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
async fn app_harness_move_forward_keeps_a_runner_send_separate_from_the_adjacent_prompt() {
    let (list, journal, newest) = translate_forward_runner_send(true).await;
    let rows = list["messages"].as_array().unwrap();
    assert_eq!(rows.len(), 5);
    assert_eq!(rows[2]["source_mid"], "m_next_user");
    assert_eq!(rows[2]["source_entry"], 3);
    assert_eq!(rows[2]["entry"], 3);
    assert_eq!(rows[3]["source_entry"], Value::Null);
    assert_eq!(rows[3]["entry"], 4);
    assert_eq!(rows[3]["added"], true);
    assert_eq!(rows[4]["source_mid"], newest);
    assert_eq!(rows[4]["source_entry"], 4);
    assert_eq!(rows[4]["entry"], 5);
    let rows = lines(journal.as_bytes());
    let carrier = rows
        .iter()
        .filter(|row| row["type"] == "user")
        .find(|row| row["message"]["content"][0]["text"] == "Another question")
        .unwrap();
    assert_eq!(
        carrier["message"]["content"][1]["text"],
        "Delivered on a model request"
    );
    // Claude needs one journal row for adjacent prompts, but the split keeps two addressable
    // messages in the imported history, with the numbers checked above.
    assert_eq!(carrier["movedPieces"], json!([1, 1]), "{carrier}");
}

async fn app_parked_claude(with_runner_send: bool) -> (Fixture, Binding, MoveFixture, [String; 2]) {
    use crate::runner::store::{
        entries::{EntryInput, SourceCheckpoint},
        harness_content::{entry_digest, served_message, ContentLocator},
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
                let profile = crate::compaction::ANTHROPIC_SERIALIZER_PROFILE;
                let served = served_message(
                    profile,
                    crate::neutral::reply_text::Cleaning::AsWritten,
                    &rows[mid]["message"],
                )
                .unwrap();
                let digest = entry_digest(&served);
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
                        entry_digest: &digest,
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
async fn app_harness_move_reverse_omits_a_dropped_runner_send_from_the_list() {
    let (f, _, request, [first, newest]) = app_parked_claude(true).await;
    let (mapped, _, _) = f
        .runner
        .test_translate(
            &request.session_ref,
            Direction::ToOpenCode,
            &request.model,
            None,
            hosts(),
            |_| {},
        )
        .await
        .unwrap();
    let list = json!(mapped.list);
    let rows = list["messages"].as_array().unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0]["source_mid"], first);
    assert_eq!(rows[0]["source_entry"], 1);
    assert_eq!(rows[1]["source_mid"], newest);
    assert_eq!(rows[1]["source_entry"], 2);
    assert_eq!(rows[1]["entry"], 2);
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
    let answer = stage_sealed(&f.runner, Direction::ToClaude, &request)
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

/// Every model that Claude Code runs can be the target, also one that a company gateway serves
/// under the gateway's own name.
#[tokio::test]
async fn app_harness_move_takes_the_newest_models_and_those_of_a_company_gateway() {
    let (f, owner, mut request) = app_source(false).await;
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
        request.model = move_in::Model {
            provider: provider.into(),
            model: model.into(),
        };
        let answer = stage_sealed(&f.runner, Direction::ToClaude, &request).await;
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
        let refused = call(&f, &carried, ABORT, json!({}), "").await.unwrap_err();
        assert_eq!(refused.code, "harness_move_not_permitted");
    }
    freeze(&f, &owner, false, "").await;
}
