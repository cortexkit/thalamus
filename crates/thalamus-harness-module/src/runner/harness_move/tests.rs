use crate::claude_code::{
    self,
    journal::{marker, Journal},
    HARNESS,
};
use crate::neutral::views::Moved;
use crate::runner::harness_move::app;
use crate::runner::harness_move::disabled_target;
use crate::runner::harness_move::files;
use crate::runner::harness_move::move_in;
use crate::runner::harness_move::reverse;
use crate::runner::harness_move::spool;
use crate::runner::harness_move::state;
use crate::runner::harness_move::transcript;
use crate::runner::harness_move::Abort;
use crate::runner::harness_move::Direction;
use crate::runner::harness_move::Head;
use crate::runner::harness_move::ParkedJournal;
use crate::runner::harness_move::Translate;
use crate::runner::harness_move::SOURCE_PAGE;
use crate::runner::harness_move::STAGING_BUDGET;
use crate::runner::harness_move::{
    mapping::{Mapping, Source},
    *,
};
use crate::runner::host::OPENCODE2;
use crate::runner::route_session_ref;
use crate::runner::Refusal;
use crate::runner::{
    stand_in::{fixture, owner, Fixture},
    tests::send,
    Binding, SendRecord, SendState,
};
use crate::runner_assembly::test_move_hosts as hosts;
use crate::runner_snapshot;
use cortexkit_role_agent_data::refs::Ref;
use files::Files;
use move_in::MoveIn;
use move_in::Setup;
use serde_json::json;
use serde_json::Value;
use state::Intent;
use state::Phase;
use std::collections::BTreeMap;
use std::io::Write;
use std::path::PathBuf;
use std::sync::Arc;
use transcript::Finished;
use transcript::MoveList;
use transcript::Transcript;
use uuid::Uuid;

#[path = "tests/app_flow.rs"]
mod app_flow;
#[path = "tests/border.rs"]
mod border;
#[path = "tests/cut_counts.rs"]
mod cut_counts;
#[path = "tests/reset.rs"]
mod reset;
#[path = "tests/sealed_calls.rs"]
mod sealed_calls;

fn user(text: &str) -> Value {
    json!({"type":"user", "text":text, "time":{"created":1000}})
}

fn assistant(provider: &str, content: Value) -> Value {
    json!({"type":"assistant", "time":{"created":2000,"completed":2100},
        "model":{"providerID":provider,"id":"claude-haiku-5-5"}, "content":content})
}

fn tool() -> Value {
    json!({"type":"tool","id":"toolu_synthetic","name":"echo","state":{
        "input":{"text":"hi"},"status":"completed","content":[{"type":"text","text":"hi"}]
    }})
}

fn map(rows: &[Value]) -> (Finished, Vec<u8>) {
    map_with_rides(rows, BTreeMap::new())
}

fn map_with_rides(
    rows: &[Value],
    mut rides: BTreeMap<String, BTreeMap<String, String>>,
) -> (Finished, Vec<u8>) {
    let mut bytes = Vec::new();
    let mut transcript = Transcript::new(
        &mut bytes,
        Uuid::nil(),
        "/synthetic",
        MoveList::new(42, spool::Spool::memory()),
        hosts(),
    );
    let mut mapping = Mapping::new(hosts().claude_journal_format().line_limit);
    for (i, row) in rows.iter().enumerate() {
        let source = Source {
            mid: format!("oc-{}", i + 1),
            ordinal: Some(i as u64 + 1),
        };
        let suffixes = rides.remove(&source.mid).unwrap_or_default();
        for mapped in mapping
            .push(source, row, suffixes, transcript.spool())
            .unwrap()
        {
            transcript.push(mapped).unwrap();
        }
    }
    for mapped in mapping.finish() {
        transcript.push(mapped).unwrap();
    }
    (transcript.finish(None).unwrap(), bytes)
}

fn lines(bytes: &[u8]) -> Vec<Value> {
    bytes
        .split(|&byte| byte == b'\n')
        .filter(|line| !line.is_empty())
        .map(|line| serde_json::from_slice(line).unwrap())
        .collect()
}

#[test]
fn harness_move_claude_journal_does_not_copy_usage() {
    let mut reply = assistant("anthropic", json!([{"type":"text","text":"reply"}]));
    reply["usage"] = json!({"input_tokens":13,"output_tokens":7});
    reply["cost"] = json!(0.01);
    let (_, bytes) = map(&[user("question"), reply]);
    let rows = lines(&bytes);
    assert!(rows.iter().any(|row| row["type"] == "assistant"));
    for row in rows {
        assert!(row.get("usage").is_none());
        assert!(row["message"].get("usage").is_none());
        assert!(row.get("requestId").is_none());
    }
}

#[test]
fn harness_move_maps_merged_and_added_rows_in_source_order() {
    let call = assistant("anthropic", json!([tool()]));
    let (mapped, bytes) = map(&[
        user("first"),
        user("second"),
        json!({"type":"system","text":"daily date"}),
        call.clone(),
        user("person after result"),
        call,
        assistant("anthropic", json!([{"type":"text","text":"newest"}])),
    ]);
    let list = json!(mapped.list);
    let messages = list["messages"].as_array().unwrap();
    assert_eq!(messages.len(), 8);
    assert_eq!(messages[0]["source_mid"], "oc-1");
    assert_eq!(
        messages[1],
        json!({"source_entry":2,"entry":null,"mid":"oc-2","source_mid":"oc-2","merged_into":1})
    );
    assert_eq!(
        messages[2],
        json!({"source_entry":3,"entry":null,"mid":"oc-3","source_mid":"oc-3"})
    );
    assert_eq!(messages[4]["source_mid"], "oc-5");
    assert_eq!(messages[4]["entry"], 3);
    assert_eq!(messages[6]["source_entry"], Value::Null);
    assert_eq!(messages[6]["entry"], 5);
    assert_eq!(messages[6]["added"], true);
    assert_eq!(list["newest"]["ordinal"], 6);
    let lines = lines(&bytes);
    assert_eq!(
        lines[0]["message"]["content"],
        json!([{"type":"text","text":"first"},{"type":"text","text":"second"}])
    );
    let merged = lines
        .iter()
        .find(|r| r["message"]["content"][1]["text"] == "person after result")
        .unwrap();
    assert_eq!(merged["message"]["content"][0]["type"], "tool_result");
    assert_eq!(
        merged["message"]["content"][0]["tool_use_id"],
        "toolu_synthetic"
    );
    assert!(merged["sourceToolAssistantUUID"].is_string());
    assert!(lines
        .iter()
        .any(|r| r["message"]["content"][0]["name"] == "mcp__thalamus__echo"));
}

#[test]
fn harness_move_names_the_result_entry_carrying_a_merged_indexed_steer() {
    let rows = [
        assistant("anthropic", json!([tool()])),
        user("person owns the results entry"),
        json!({"type":"synthetic","text":"indexed steer", "time":{"created":2000},
            "metadata":{"cortexkit_delivery":{"mode":"steer"}}}),
        assistant("anthropic", json!([{"type":"text","text":"newest"}])),
    ];
    let (mapped, bytes) = map(&rows);
    let list = json!(mapped.list);
    assert_eq!(
        list["messages"][2],
        json!({"source_entry":3,"source_mid":"oc-3","mid":"oc-3","entry":null,"merged_into":2})
    );
    assert!(lines(&bytes)
        .iter()
        .any(|row| row["message"]["content"][0]["type"] == "tool_result"
            && row["message"]["content"][2]["text"] == "indexed steer"));
}

#[test]
fn harness_move_keeps_a_result_ride_in_its_output_without_a_list_row() {
    let rows = [
        user("question"),
        assistant("anthropic", json!([tool()])),
        assistant("anthropic", json!([{"type":"text","text":"newest"}])),
    ];
    let rendered = "\n\nsteering receipt only";
    let (mapped, bytes) = map_with_rides(
        &rows,
        BTreeMap::from([(
            "oc-2".into(),
            BTreeMap::from([("oc-2/toolu_synthetic".into(), rendered.into())]),
        )]),
    );
    let list = json!(mapped.list);
    assert_eq!(
        list["messages"].as_array().unwrap().len(),
        4,
        "three source entries and their one added result: {list}"
    );
    assert_eq!(list["messages"][2]["added"], true);
    assert!(list["messages"][2].get("source_mid").is_none());
    let expected = format!("hi{rendered}");
    assert!(lines(&bytes)
        .iter()
        .any(|row| row["message"]["content"][0]["type"] == "tool_result"
            && row["message"]["content"][0]["content"][0]["text"] == expected));
    assert!(!list.to_string().contains("steering receipt only"));
}

#[test]
fn harness_move_journal_resolves_content_ids_and_the_latest_entry_before_resume() {
    let repeated = assistant("anthropic", json!([{"type":"text","text":"same answer"}]));
    let (mapped, bytes) = map(&[user("one"), repeated.clone(), user("two"), repeated]);
    let mut file = tempfile::NamedTempFile::new().unwrap();
    file.write_all(&bytes).unwrap();
    let mut journal = Journal::new(file.path());
    journal.refresh().unwrap();
    let entries = journal.entries(true).unwrap();
    assert_eq!(entries.len(), 4);
    assert_eq!(entries[3].mid, format!("{}.1", entries[1].mid));
    let newest = mapped.list.newest.unwrap();
    assert_eq!(newest.mid, entries[3].mid);
    let rows = journal.transcript_rows(true, &[&newest.mid]).unwrap();
    let entry = crate::neutral::claude_code::entry(
        0,
        &rows[&newest.mid],
        newest.ordinal,
        &Default::default(),
        &Default::default(),
    )
    .unwrap()
    .unwrap();
    let mut mapped_tail = [entry];
    crate::neutral::number(42, &mut mapped_tail);
    assert_eq!(newest.digest.as_ref(), Some(&mapped_tail[0].digest));
    assert_eq!(mapped.cut.unwrap().mid, entries[2].mid);

    let lines = lines(&bytes);
    let at = lines
        .iter()
        .position(|row| row["subtype"] == "compact_boundary")
        .unwrap();
    assert_eq!(lines[at - 1]["type"], "api-request");
    assert_eq!(lines[at - 1]["tail"].as_array().unwrap().len(), 3);
    assert_eq!(lines[at]["parentUuid"], Value::Null);
    assert!(lines[at]["logicalParentUuid"].is_string());
    assert_eq!(lines[at + 1]["parentUuid"], lines[at]["uuid"]);
    let marker = lines[at + 1]["message"]["content"].as_str().unwrap();
    assert!(marker::id_of(marker).is_some());
    assert_eq!(
        lines[at + 3]["message"]["content"],
        marker::command_record(marker)
    );
    assert_eq!(lines.last().unwrap()["tail"].as_array().unwrap().len(), 1);
}

#[test]
fn harness_move_resume_omits_only_the_known_standalone_marker() {
    let (mapped, translated) = map(&[
        user("old"),
        assistant("anthropic", json!([{"type":"text","text":"newest"}])),
    ]);
    let tail = mapped.list.newest.unwrap().mid;
    let rows = lines(&translated);
    let known_marker = rows
        .iter()
        .find_map(|r| {
            r["message"]["content"]
                .as_str()
                .filter(|text| marker::id_of(text).is_some())
        })
        .unwrap();
    let next = json!({"role":"user","content":"first resumed prompt"});
    let next_hash = crate::claude_code::journal::message_hash(&next);
    for (marker_text, five, position) in [
        (known_marker, false, 1),
        (
            "<thalamus-marker id=\"other\" checkpoint=\"42\"/>",
            false,
            2,
        ),
        (known_marker, true, 2),
    ] {
        let command = marker::command_record(marker_text);
        let mut blocks: Vec<_> = [marker_text, marker::CAVEAT, &command]
            .into_iter()
            .map(|text| json!({"type":"text","text":format!("{text}\n")}))
            .collect();
        blocks.push(json!({"type":"text","text":format!("{}{}",marker::COMPACTED,if five {"\n"} else {""})}));
        if five {
            blocks.push(json!({"type":"text","text":"not solely the marker"}));
        }
        let body = json!({"role":"user","content":blocks});
        let hash = crate::claude_code::journal::message_hash(&body);
        let mut file = tempfile::NamedTempFile::new().unwrap();
        file.write_all(&translated).unwrap();
        for row in [
            json!({"type":"api-request-blob","hash":hash,"message":body}),
            json!({"type":"api-request-blob","hash":next_hash,"message":next}),
            json!({"type":"api-request","id":"resume","base":null,"keep":0,"tail":[hash,tail,next_hash]}),
            json!({"type":"api-request","id":"extended","base":"resume","keep":3,"tail":[]}),
        ] {
            writeln!(file, "{row}").unwrap();
        }
        let mut journal = Journal::new(file.path());
        journal.refresh().unwrap();
        let entries = journal.entries(true).unwrap();
        assert_eq!(entries[position].mid, tail);
        assert_eq!(entries.len(), position + 2);
    }
}

#[test]
fn harness_move_resume_keeps_the_native_effort_frame_out_of_the_moved_ordinals_only() {
    use crate::claude_code::journal::{message_hash, MOVE_IN_REQUEST_SOURCE};
    let captured: Value = serde_json::from_str(include_str!(
        "../../../../thalamus-harness-runner/src/runner/harness_move/resume-tail.json"
    ))
    .unwrap();
    let tail: Vec<String> = serde_json::from_value(captured["tail"].clone()).unwrap();
    let blobs = captured["blobs"].as_array().unwrap();
    assert_eq!(
        blobs[2]["message"]["content"][0]["text"],
        "# Synthetic environment\nThis fictional context block is not a marker or an effort record."
    );
    for blob in blobs {
        assert_eq!(
            message_hash(&blob["message"]),
            blob["hash"],
            "fixture's native blob hash changed"
        );
    }
    let (mapped, translated) = map(&[
        user("old"),
        assistant(
            "anthropic",
            json!([{"type":"text","text":"NEWEST-SYNTHETIC-ANSWER"}]),
        ),
    ]);
    let newest = mapped.list.newest.unwrap().mid;
    assert_eq!(newest, tail[2]);
    let original = lines(&translated)
        .into_iter()
        .find_map(|r| {
            r["message"]["content"]
                .as_str()
                .filter(|text| marker::id_of(text).is_some())
                .map(str::to_owned)
        })
        .unwrap();
    let recorded = blobs[0]["message"]["content"][0]["text"]
        .as_str()
        .unwrap()
        .trim_end();
    let rows = String::from_utf8(translated).unwrap().replace(
        Value::String(original).to_string().trim_matches('"'),
        Value::String(recorded.into()).to_string().trim_matches('"'),
    );
    let prompt = json!({"role":"user","content":"FIRST-SYNTHETIC-PROMPT"});
    assert_eq!(message_hash(&prompt), tail[3]);
    for translated in [false, true] {
        let rows = if translated {
            rows.clone()
        } else {
            rows.replace(MOVE_IN_REQUEST_SOURCE, "sdk")
        };
        let mut file = tempfile::NamedTempFile::new().unwrap();
        file.write_all(rows.as_bytes()).unwrap();
        for blob in blobs {
            writeln!(file, "{blob}").unwrap();
        }
        writeln!(
            file,
            "{}",
            json!({"type":"api-request-blob","hash":tail[3],"message":prompt})
        )
        .unwrap();
        writeln!(
            file,
            "{}",
            json!({"type":"api-request","id":"real","base":null,"keep":0,"tail":tail})
        )
        .unwrap();
        let mut journal = Journal::new(file.path());
        journal.refresh().unwrap();
        let entries = journal.entries(false).unwrap();
        let at = if translated { 1 } else { 3 };
        assert_eq!(entries[at].mid, newest);
        assert_eq!(entries.len(), at + 3);
        assert_eq!(entries.last().unwrap().mid, tail[4]);
        if translated {
            let known = journal.known(false, &tail[1..]).unwrap();
            assert_eq!(known[0].as_ref().unwrap().ordinal, 0);
            assert_eq!(known[1].as_ref().unwrap().ordinal, 2);
            assert!(known.iter().all(Option::is_some));
        } else {
            assert_eq!(entries[2].mid, tail[1]);
        }
        writeln!(
            file,
            "{}",
            json!({"type":"api-request","id":"follow","base":"real","keep":3,"tail":[]})
        )
        .unwrap();
        journal.refresh().unwrap();
        let entries = journal.entries(false).unwrap();
        assert_eq!(entries.len(), at + 1);
        assert_eq!(entries[at].mid, newest);
    }
}

#[test]
fn harness_move_keeps_only_anthropic_signed_reasoning_and_writes_images_inline() {
    let mut image = user("with image");
    image["files"] = json!([{"mime":"image/png","data":"AA=="}]);
    let (_, bytes) = map(&[
        image,
        assistant(
            "anthropic",
            json!([
                {"type":"reasoning","text":"sealed","native":{"signature":"synthetic-signature"}},
                {"type":"reasoning","text":"do not emit unsigned"},
                {"type":"reasoning","text":"do not emit local marker","native":{"signature":"cortexkit-server-fallback-v1:synthetic"}},
                {"type":"text","text":"public"}
            ]),
        ),
        assistant(
            "google",
            json!([
                {"type":"reasoning","text":"do not emit foreign","native":{"signature":"not-anthropic"}},
                {"type":"text","text":"newest"}
            ]),
        ),
    ]);
    assert!(!String::from_utf8_lossy(&bytes).contains("do not emit"));
    let lines = lines(&bytes);
    assert_eq!(
        lines[0]["message"]["content"][1],
        json!({"type":"image","source":{
        "type":"base64","data":"AA==","media_type":"image/png"}})
    );
    let thinking = lines
        .iter()
        .position(|row| row["message"]["content"][0]["type"] == "thinking")
        .unwrap();
    assert_eq!(
        lines[thinking]["message"]["content"][0],
        json!({"type":"thinking","thinking":"sealed","signature":"synthetic-signature"})
    );
    assert_eq!(
        lines[thinking]["message"]["id"],
        lines[thinking + 1]["message"]["id"]
    );
    assert_eq!(lines[thinking + 1]["apiBlockIndex"], 1);
}

#[test]
fn harness_move_management_binds_modules_to_the_old_chat_and_keeps_the_operator_route() {
    use subc_protocol::Principal;
    let binding = owner();
    let prefrontal = binding.principal.as_ref().unwrap();
    let unrelated = Principal::Reserved {
        module_id: "some-module".into(),
    };
    for method in [TRANSLATE, ABORT, RESET_DESTINATION] {
        assert!(matches!(
            admit(method, Some(&Principal::Direct), false, None),
            Ok(app::Route::Operator)
        ));
        assert_eq!(
            admit(method, Some(&Principal::Direct), true, Some(&binding))
                .unwrap_err()
                .code,
            "caller_forbidden"
        );
        assert_eq!(
            admit(method, Some(&unrelated), false, Some(&binding))
                .unwrap_err()
                .code,
            "caller_forbidden"
        );
        assert_eq!(
            admit(method, None, false, Some(&binding)).unwrap_err().code,
            "caller_forbidden"
        );
    }
    for method in [FREEZE, TRANSLATE, INSTALL_VIEW, ABORT, RESET_DESTINATION] {
        assert!(
            matches!(admit(method, Some(prefrontal), true, Some(&binding)), Ok(app::Route::Session(bound)) if bound.session_ref().unwrap() == binding.session_ref().unwrap())
        );
        assert_eq!(
            admit(method, Some(prefrontal), false, None)
                .unwrap_err()
                .code,
            "transient"
        );
    }
    record_refusal(
        "caller_forbidden",
        &admit(TRANSLATE, Some(&unrelated), false, Some(&binding)).unwrap_err(),
    );
    assert_eq!(
        operation(br#"{"method":"harness_move.abort","params":{}}"#),
        Some(ABORT)
    );
    assert_eq!(
        operation(br#"{"method":"harness_move.reset_destination","params":{}}"#),
        Some(RESET_DESTINATION)
    );
}

#[test]
fn harness_move_resumes_partial_publication_without_replacing_an_occupied_path() {
    let root = tempfile::tempdir().unwrap();
    let root = std::fs::canonicalize(root.path()).unwrap();
    let intent = Intent {
        id: Uuid::new_v4(),
        destination: "synthetic".into(),
        session_name: None,
        folder: "/synthetic".into(),
        claude_project: Some("/synthetic".into()),
        project: None,
        agent: "synthetic-agent".into(),
        setup: Setup {
            preset: Some("head".into()),
            model: target_model(),
        },
        border: None,
        to: None,
        elsewhere: None,
    };
    let files = Files::new(&root, &intent, hosts());
    files.prepare().unwrap();
    files::write(&files.staged_file, &json!({"synthetic":"journal"})).unwrap();
    files::write(&files.staged_list, &json!({"synthetic":"move list"})).unwrap();
    let deadline = std::time::Instant::now() + STAGING_BUDGET;
    let journal = files::Seal::record(&files.staged_file, deadline).unwrap();
    let list = files::Seal::record(&files.staged_list, deadline).unwrap();
    let file = files.file.as_ref().unwrap();
    std::fs::write(file, b"unrelated").unwrap();
    assert!(files.publish(&journal, &list).is_err());
    assert_eq!(std::fs::read(file).unwrap(), b"unrelated");
    assert!(!files.list.exists());
    std::fs::remove_file(file).unwrap();
    // Matching bytes do not make a separately created file ours to remove.
    std::fs::copy(&files.staged_file, file).unwrap();
    assert!(files.publish(&journal, &list).is_err());
    assert!(files.discard(Some((&journal, &list))).is_err());
    assert!(file.exists());
    std::fs::remove_file(file).unwrap();
    // The failed process linked the journal, but had not linked the move list.
    std::fs::hard_link(&files.staged_file, file).unwrap();
    files.publish(&journal, &list).unwrap();
    assert!(list.open(&files.list).is_ok());
    files.discard(Some((&journal, &list))).unwrap();
    assert!(!file.exists() && !files.list.exists());
}

#[tokio::test]
#[cfg(unix)]
async fn harness_move_claude_attachment_uses_canonical_folder_and_requires_its_journal() {
    use crate::runner::store::harness_content::ContentLocator;

    let (f, _, request) = source(false).await;
    let root = f._dir.path();
    let project = root.join("actual-project");
    let alias = root.join("project-alias");
    std::fs::create_dir(&project).unwrap();
    std::os::unix::fs::symlink(&project, &alias).unwrap();
    let mut session = f.runner.session(&request.session_ref).unwrap().unwrap();
    session.project_root = alias.to_str().unwrap().into();
    session.launch.project_root = session.project_root.clone();
    f.runner
        .store
        .write(&request.session_ref, |tx| {
            tx.put_session(&session, f.runner.now())
        })
        .unwrap();
    f.runner.set_harness_move_root(root.to_path_buf());
    let (head, intent, _, _) = f
        .runner
        .freeze_translation(Direction::ToClaude, &request)
        .unwrap();
    let files = Files::new(root, &intent, hosts());
    let ready = f
        .runner
        .stage_translation(&files, &head, &request.session_ref, &intent)
        .await
        .unwrap();
    f.runner
        .publish_translation(&head, &files, &intent, &ready)
        .await
        .unwrap();
    let expected = crate::claude_code::process::session_file(
        &root.join("claude-code/sessions").join(intent.native()),
        &project.canonicalize().unwrap(),
        intent.id,
    );
    assert_eq!(files.file.as_deref(), Some(expected.as_path()));
    let locator = ContentLocator::ClaudeCode {
        file: expected.clone(),
        session: intent.native(),
    };
    f.runner
        .validate_move_attachment(&intent, &ready, Some(&locator))
        .await
        .unwrap();
    std::fs::remove_file(expected).unwrap();
    let refusal = f
        .runner
        .validate_move_attachment(&intent, &ready, Some(&locator))
        .await
        .unwrap_err();
    assert!(
        refusal.message.contains("abort is still available"),
        "{refusal:?}"
    );
    assert_eq!(
        f.runner
            .abort_translation(Abort {
                session_ref: request.session_ref
            })
            .await
            .unwrap(),
        json!({"aborted":true})
    );
}

#[tokio::test]
async fn harness_move_refuses_modified_staging_before_the_first_link() {
    let (f, _, request) = source(false).await;
    f.runner.set_harness_move_root(f._dir.path().to_path_buf());
    let (head, intent, _, _) = f
        .runner
        .freeze_translation(Direction::ToClaude, &request)
        .unwrap();
    let files = Files::new(f._dir.path(), &intent, hosts());
    let ready = f
        .runner
        .stage_translation(&files, &head, &request.session_ref, &intent)
        .await
        .unwrap();
    let journal = std::fs::read(&files.staged_file).unwrap();
    let list = std::fs::read(&files.staged_list).unwrap();
    let mut changed_list: Value = serde_json::from_slice(&list).unwrap();
    changed_list["newest"]["mid"] = json!("changed-tail");
    for (path, changed, original) in [
        (&files.staged_file, b"{}\n".to_vec(), &journal),
        (
            &files.staged_list,
            serde_json::to_vec(&changed_list).unwrap(),
            &list,
        ),
    ] {
        std::fs::write(path, changed).unwrap();
        let refusal = f
            .runner
            .publish_translation(&head, &files, &intent, &ready)
            .await
            .unwrap_err();
        assert!(refusal.message.contains("recorded digest"), "{refusal:?}");
        assert!(!files.file.as_ref().unwrap().exists());
        assert!(!files.list.exists());
        std::fs::write(path, original).unwrap();
    }
    f.runner
        .publish_translation(&head, &files, &intent, &ready)
        .await
        .unwrap();
    let reply = f
        .runner
        .abort_translation(Abort {
            session_ref: request.session_ref.clone(),
        })
        .await
        .unwrap();
    assert_eq!(reply, json!({"aborted":true}));
    assert!(f.runner.store.cuts.gate.check(&request.session_ref).is_ok());
    assert!(!files.file.unwrap().exists() && !files.list.exists());
}

#[tokio::test]
async fn harness_move_unpublished_staging_failure_thaws_in_the_same_call() {
    for disk in [false, true] {
        let (f, _, request) = source(false).await;
        f.runner.set_harness_move_root(f._dir.path().to_path_buf());
        let (head, intent, _, _) = f
            .runner
            .freeze_translation(Direction::ToClaude, &request)
            .unwrap();
        let files = Files::new(f._dir.path(), &intent, hosts());
        if disk {
            let parent = files.staged_file.parent().unwrap();
            std::fs::create_dir_all(parent.parent().unwrap()).unwrap();
            std::fs::write(parent, b"not a directory").unwrap();
        } else {
            f.host.forget();
        }
        let refusal = f
            .runner
            .stage_translation(&files, &head, &request.session_ref, &intent)
            .await
            .err()
            .unwrap();
        assert!(
            refusal
                .message
                .contains(if disk { "not a directory" } else { "message" }),
            "{refusal:?}"
        );
        assert!(refusal.message.contains("source was thawed"), "{refusal:?}");
        assert!(f.runner.store.cuts.gate.check(&request.session_ref).is_ok());
        assert!(f
            .store
            .with_read(|tx| state::at_source(tx, &request.session_ref))
            .unwrap()
            .is_none());
        assert!(!files.file.unwrap().exists() && !files.list.exists());
    }
}

#[tokio::test]
async fn harness_move_abort_requires_opencode_only_after_import_may_have_reached_it() {
    for ambiguous in [false, true] {
        let (f, _, request) = source_in(Direction::ToOpenCode, false).await;
        f.runner.set_harness_move_root(f._dir.path().to_path_buf());
        let (head, intent, _, _) = f
            .runner
            .freeze_translation(Direction::ToOpenCode, &request)
            .unwrap();
        let ready = Ready {
            journal: files::Seal::default(),
            list: files::Seal::default(),
            spool: String::new(),
            cut: "msg_cut".into(),
            tail: transcript::Position {
                mid: "msg_tail".into(),
                ordinal: 2,
                digest: None,
            },
            numbers: None,
            tag_floor: 0,
            checkpoint: None,
            import_may_have_reached_host: ambiguous,
            list_info: None,
            after_border: None,
        };
        assert_eq!(head.session.harness, HARNESS);
        f.store
            .with_conn_fenced(|tx| state::stage(tx, &intent, Phase::Ready, Some(ready)))
            .unwrap();
        let abort = f
            .runner
            .abort_translation(Abort {
                session_ref: request.session_ref.clone(),
            })
            .await;
        if ambiguous {
            let refusal = abort.unwrap_err();
            assert!(
                refusal.message.contains("OpenCode 2 host is not enabled"),
                "{refusal:?}"
            );
            assert!(f
                .runner
                .store
                .cuts
                .gate
                .check(&request.session_ref)
                .is_err());
            let (_, phase, _) = f
                .store
                .with_read(|tx| state::at_source(tx, &request.session_ref))
                .unwrap()
                .unwrap();
            assert!(matches!(phase, Phase::Aborting));
        } else {
            assert_eq!(abort.unwrap(), json!({"aborted":true}));
            assert!(f.runner.store.cuts.gate.check(&request.session_ref).is_ok());
        }
    }
}

#[tokio::test]
async fn harness_move_recovery_retries_a_pending_source_but_leaves_a_committed_source_frozen() {
    let (mut f, _, request) = source(false).await;
    let reference = &request.session_ref;
    f.runner.set_harness_move_root(f._dir.path().to_path_buf());
    let (head, intent, _, _) = f
        .runner
        .freeze_translation(Direction::ToClaude, &request)
        .unwrap();
    let files = Files::new(f._dir.path(), &intent, hosts());
    let ready = f
        .runner
        .stage_translation(&files, &head, reference, &intent)
        .await
        .unwrap();
    f.runner
        .publish_translation(&head, &files, &intent, &ready)
        .await
        .unwrap();

    f.restart();
    f.runner.recover().await.unwrap();
    let status = f.runner.recovery_status();
    let retry = status["pending"]
        .as_array()
        .unwrap()
        .iter()
        .find(|entry| entry["session_ref"] == *reference)
        .expect("a pending move's frozen source still retries");
    assert_eq!(retry["attempts"], 1);
    // The move still freezes the source, so recovery waits for it without reading.
    assert_eq!(retry["last_error"], "session_moving");

    let mut destination = head.session.clone();
    destination.harness = HARNESS.into();
    destination.session = intent.route_name();
    destination.lineage = format!("lin_move_{}", intent.id.simple());
    destination.host = None;
    f.runner
        .store
        .write(&intent.destination, |tx| {
            tx.put_session(&destination, f.runner.now())?;
            assert!(runner_snapshot::take_pending(tx.tx, &intent.destination).unwrap());
            state::commit(tx.tx, &intent)
        })
        .unwrap();

    f.restart();
    let frozen_source = || {
        assert!(matches!(
            f.runner.store.cuts.gate.check(reference),
            Err(crate::agent_data::freeze::Frozen::Moving(cut)) if cut == intent.cut_id()
        ));
        f.runner
            .store
            .read(reference, |tx| {
                let record = tx.session::<Value>()?.expect("the source still exists");
                let events: i64 = tx.tx.query_row(
                    "SELECT count(*) FROM harness_runner_event WHERE session_ref=?1",
                    [reference],
                    |row| row.get(0),
                )?;
                Ok((record, events))
            })
            .unwrap()
    };
    let before = frozen_source();
    f.runner.recover().await.unwrap();
    let status = f.runner.recovery_status();
    assert!(
        status["pending"]
            .as_array()
            .unwrap()
            .iter()
            .all(|entry| entry["session_ref"] != *reference),
        "a committed move's source must not be retried: {status}"
    );
    assert_eq!(frozen_source(), before);
}

#[tokio::test]
async fn harness_move_release_erases_only_the_committed_source_and_its_list() {
    use std::sync::atomic::Ordering;

    let (f, binding, request) = source(false).await;
    f.runner.set_harness_move_root(f._dir.path().to_path_buf());
    let (head, intent, _, _) = f
        .runner
        .freeze_translation(Direction::ToClaude, &request)
        .unwrap();
    let files = Files::new(f._dir.path(), &intent, hosts());
    let ready = f
        .runner
        .stage_translation(&files, &head, &request.session_ref, &intent)
        .await
        .unwrap();
    f.runner
        .publish_translation(&head, &files, &intent, &ready)
        .await
        .unwrap();
    let mut destination = head.session.clone();
    destination.harness = HARNESS.into();
    destination.session = intent.route_name();
    destination.host = None;
    f.runner
        .store
        .write(&intent.destination, |tx| {
            tx.put_session(&destination, f.runner.now())?;
            assert!(runner_snapshot::take_pending(tx.tx, &intent.destination).unwrap());
            state::commit(tx.tx, &intent)
        })
        .unwrap();
    let destination_state = || {
        f.runner
            .store
            .read(&intent.destination, |tx| {
                Ok(runner_snapshot::snapshot(tx.tx, &intent.destination))
            })
            .unwrap()
            .unwrap()
    };
    let before = destination_state();
    f.host
        .retirement_reader_ready
        .store(false, Ordering::SeqCst);
    assert_eq!(
        f.call(&binding, "session.release", json!({}))
            .await
            .unwrap()["state"],
        "pending"
    );
    assert!(files.list.exists());
    assert!(f
        .runner
        .store
        .cuts
        .gate
        .check(&request.session_ref)
        .is_err());

    f.host.retirement_reader_ready.store(true, Ordering::SeqCst);
    assert_eq!(
        f.call(&binding, "session.release", json!({}))
            .await
            .unwrap()["state"],
        "deleted"
    );
    assert!(!files.list.exists());
    assert!(files.file.unwrap().exists());
    assert_eq!(destination_state(), before);
    assert!(!f
        .store
        .with_read(|tx| state::owns_cut(tx, &intent.cut_id()))
        .unwrap());
    assert!(f
        .runner
        .session(&request.session_ref)
        .unwrap()
        .unwrap()
        .expired_at
        .is_some());
}

fn record_refusal(code: &str, refusal: &Refusal) {
    assert_eq!(refusal.code, code);
    if let Some(dir) = std::env::var_os("THALAMUS_MOVE_UNIT_EVIDENCE") {
        let dir = std::path::PathBuf::from(dir);
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(
            dir.join(format!("refused-{code}.json")),
            serde_json::to_vec_pretty(refusal).unwrap(),
        )
        .unwrap();
    }
}

async fn source(active: bool) -> (Fixture, Binding, Translate) {
    source_in(Direction::ToClaude, active).await
}

async fn source_in(direction: Direction, active: bool) -> (Fixture, Binding, Translate) {
    let f = crate::runner::stand_in::fixture_for(direction.source().unwrap());
    source_with_fixture(direction, active, f, true).await
}

async fn source_with_fixture(
    direction: Direction,
    active: bool,
    f: Fixture,
    compaction: bool,
) -> (Fixture, Binding, Translate) {
    let mut binding = owner();
    binding.identity = subc_protocol::BindIdentity::new(direction.source().unwrap(), "s1");
    binding.set_folder(f._dir.path().to_str().unwrap());
    let reference = binding.session_ref().unwrap();
    Box::pin(f.call(&binding, "session.send", send("First turn", "test-first")))
        .await
        .unwrap();
    f.handover_finished(&reference).await;
    if !active {
        f.host.answer(&f.host.only(), "Newest answer");
        f.observe(&reference).await;
    }
    let mut record = f.runner.session(&reference).unwrap().unwrap();
    record.launch.agent = Some("synthetic-agent".into());
    if compaction {
        record.compaction = Some(fake_compaction());
    }
    f.runner
        .store
        .write(&reference, |tx| {
            if direction == Direction::ToOpenCode && !active {
                // The stand-in answers in the OpenCode row format. Settle its fake
                // delivery directly instead of asking the Claude intake to read it.
                for mut run in tx.live_runs::<crate::runner::RunRecord>()? {
                    run.state = "completed".into();
                    tx.put_run(&run.run_id, &run)?;
                }
                for mut send in tx.live_sends::<SendRecord>()? {
                    send.state = SendState::Expired;
                    tx.put_send(&send.send_id, &send)?;
                }
            }
            tx.put_session(&record, f.runner.now())
        })
        .unwrap();
    let newest = f
        .runner
        .store
        .snapshot(&reference, |tx| tx.entry_catalog(&record.lineage))
        .unwrap()
        .last_mid;
    (
        f,
        binding,
        Translate {
            session_ref: reference,
            to: direction.target().into(),
            model: target_model(),
            session_name: (direction == Direction::ToClaude)
                .then(|| "ses_1234567890abcdef1234567890abcdef".into()),
            through_mid: newest,
            dry_run: false,
            border: None,
        },
    )
}

fn fake_compaction() -> crate::neutral::session::Item {
    serde_json::from_value(json!({"provider":"magic-context","preset":"head"})).unwrap()
}

fn target_model() -> move_in::Model {
    move_in::Model {
        provider: "anthropic".into(),
        model: "claude-haiku-5-5".into(),
    }
}

fn claude_message(role: &str, content: Value) -> Value {
    json!({"type":"message","time":{"created":2000},"message":{"role":role,"content":content}})
}

async fn map_reverse(rows: &[Option<Value>]) -> (Value, Value) {
    map_reverse_for(rows, false).await
}

async fn map_reverse_for(rows: &[Option<Value>], broca: bool) -> (Value, Value) {
    let (f, _, request) = source(false).await;
    let mut source = f.runner.session(&request.session_ref).unwrap().unwrap();
    source.launch.model = Some(target_model().open());
    let mut bytes = Vec::new();
    let transcript = reverse::Transcript::new(
        &mut bytes,
        &request.session_ref,
        Uuid::nil(),
        &source,
        &request.model,
        MoveList::new(42, spool::Spool::memory()),
        hosts(),
    )
    .unwrap();
    let mut transcript = if broca {
        transcript.for_broca()
    } else {
        transcript
    };
    for (i, body) in rows.iter().enumerate() {
        transcript
            .push(
                Source {
                    mid: format!("cc-{i}"),
                    ordinal: Some(i as u64 + 1),
                },
                body.as_ref(),
            )
            .unwrap();
    }
    let finished = transcript.finish(Some((42, 42))).unwrap();
    (
        json!(finished.list),
        serde_json::from_slice(&bytes).unwrap(),
    )
}

fn claude_call(id: &str) -> Option<Value> {
    Some(claude_message(
        "assistant",
        json!([{"type":"tool_use","id":id,"name":"mcp__thalamus__echo","input":{"text":"hi"}}]),
    ))
}

/// OpenCode 2 refuses a finished call whose content is an empty list. Model Runner reads the list
/// as the source has it, and an empty text would be a part that the chat never had.
#[tokio::test]
async fn harness_move_reverse_writes_an_empty_answer_as_its_reader_takes_it() {
    for (broca, content) in [
        (false, json!([{"type":"text","text":""}])),
        (true, json!([])),
    ] {
        let answer = json!([{"type":"tool_result","tool_use_id":"call_1","content":[]}]);
        let rows = [
            claude_call("call_1"),
            Some(claude_message("user", answer)),
            Some(claude_message(
                "assistant",
                json!([{"type":"text","text":"Done."}]),
            )),
        ];
        let (_, export) = map_reverse_for(&rows, broca).await;
        let parts = export["messages"][0]["content"].as_array().unwrap();
        let call = parts.iter().find(|part| part["type"] == "tool").unwrap();
        assert_eq!(call["state"]["status"], "completed");
        assert_eq!(
            call["state"]["content"], content,
            "for Model Runner: {broca}"
        );
    }
}

#[tokio::test]
async fn harness_move_reverse_parked_journal_reads_at_most_one_index_page() {
    let rows = (0..128 * SOURCE_PAGE)
        .map(|i| {
            assistant(
                "anthropic",
                json!([{"type":"text","text":format!("answer {i}")}]),
            )
        })
        .collect::<Vec<_>>();
    let (mapped, bytes) = map(&rows);
    let list = json!(mapped.list);
    let mids = list["messages"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| row["mid"].as_str().unwrap().to_owned())
        .collect::<Vec<_>>();
    let mut file = tempfile::NamedTempFile::new().unwrap();
    file.write_all(&bytes).unwrap();
    let (f, _, request) = source(false).await;
    let mut session = f.runner.session(&request.session_ref).unwrap().unwrap();
    session.host = None;
    session.content = Some(
        crate::runner::store::harness_content::ContentLocator::ClaudeCode {
            file: file.path().to_owned(),
            session: Uuid::nil().to_string(),
        },
    );
    let sources = crate::runner::store::harness_content::ContentSources::new(
        crate::runner_assembly::adapters(),
    );
    let journal = ParkedJournal::open(&request.session_ref, &session, &sources).unwrap();
    assert_eq!(journal.0.journal_read_bytes(), (0, 0));
    let error = journal.rows(mids.clone()).await.unwrap_err();
    assert!(error.message.contains("exceeds one source index page"));

    for (page, mids) in mids.chunks(SOURCE_PAGE).take(3).enumerate() {
        let reader = ParkedJournal::open(&request.session_ref, &session, &sources).unwrap();
        let rows = reader.rows(mids.to_vec()).await.unwrap();
        assert_eq!(rows.len(), SOURCE_PAGE);
        assert_eq!(
            rows[&mids[0]]["message"]["content"][0]["text"],
            format!("answer {}", page * SOURCE_PAGE)
        );
    }
    let (scan, bodies) = journal.0.journal_read_bytes();
    assert_eq!(scan, bytes.len() as u64, "one cold index scan");
    assert!(
        bodies > 0 && bodies < scan / 8,
        "the three pages read {bodies} body bytes after scanning {scan}"
    );
    eprintln!("HARNESS_MOVE_PARKED_JOURNAL_BYTES scan={scan} bodies={bodies} pages=3");
}

#[tokio::test]
async fn harness_move_display_pages_leave_the_writer_available_to_other_heads() {
    let (f, _, request) = source(false).await;
    let spool = spool::Spool::temporary(f._dir.path()).unwrap();
    spool.finish(0, &None).unwrap();
    let facts = json!({"dialect":"1.0","catalog_digest":"c".repeat(64)}).to_string();
    f.runner
        .store
        .write(&request.session_ref, |tx| {
            for id in 0..300 {
                tx.tx.execute(
                    "INSERT INTO harness_runner_imported_display VALUES (?1,'rich_ui',?2,?3)",
                    rusqlite::params![request.session_ref, id.to_string(), facts],
                )?;
            }
            Ok(())
        })
        .unwrap();
    f.runner
        .store
        .read(&request.session_ref, |tx| {
            spool.collect_facts(tx.tx, &request.session_ref, false, false)
        })
        .unwrap();
    let stage = "synthetic-unadmitted-destination";
    let other = "synthetic-unrelated-session";
    let (entered, entered_rx) = std::sync::mpsc::channel();
    let (written, written_rx) = std::sync::mpsc::channel();
    let writer_store = f.runner.store.clone();
    let writer = std::thread::spawn(move || {
        entered_rx.recv().unwrap();
        writer_store.write(other, |tx| {
            tx.tx.execute("INSERT INTO harness_runner_imported_display VALUES (?1,'rich_ui','other','{}')", [other])
        }).unwrap();
        written.send(()).unwrap();
    });
    let mut pages = 0;
    spool
        .publish_display(&f.runner.store, stage, || {
            pages += 1;
            if pages == 1 {
                entered.send(()).unwrap();
                written_rx
                    .recv_timeout(std::time::Duration::from_secs(5))
                    .unwrap();
            }
        })
        .unwrap();
    writer.join().unwrap();
    assert_eq!(pages, 3);
    assert!(f.runner.session(stage).unwrap().is_none());
    eprintln!("HARNESS_MOVE_DISPLAY_FACT_PAGES {pages}; unrelated writer committed while publication was paused");
}

#[test]
fn harness_move_refuses_a_merged_claude_row_before_it_exceeds_the_line_limit() {
    let list = MoveList::new(0, spool::Spool::memory());
    let mut mapping = Mapping::new(hosts().claude_journal_format().line_limit);
    let chunk = user(&"a".repeat(1024 * 1024));
    for ordinal in 1..128 {
        let rows = mapping
            .push(
                Source {
                    mid: format!("row-{ordinal}"),
                    ordinal: Some(ordinal),
                },
                &chunk,
                BTreeMap::new(),
                &list.messages,
            )
            .unwrap();
        assert!(rows.is_empty());
    }
    let error = mapping
        .push(
            Source {
                mid: "overflow".into(),
                ordinal: Some(128),
            },
            &chunk,
            BTreeMap::new(),
            &list.messages,
        )
        .err()
        .unwrap();
    assert_eq!(
        error,
        "merged Claude Code user row would exceed the journal line limit"
    );
    assert!(list.newest.is_none());
    eprintln!(
        "HARNESS_MOVE_MERGED_ROW refused at 128 consecutive 1 MiB users before native output"
    );
}

#[tokio::test]
async fn harness_move_reverse_seeds_part_numbers_without_claiming_intake() {
    let (f, _, request) = source(false).await;
    let session = f.runner.session(&request.session_ref).unwrap().unwrap();
    let setup = Setup::source(&session, &request.model).unwrap();
    let intent = Intent::new(Uuid::new_v4(), &session, Direction::ToOpenCode, setup, None).unwrap();
    let newest = "msg_still_in_the_host";
    let ready = Ready {
        journal: files::Seal::default(),
        list: files::Seal::default(),
        spool: String::new(),
        cut: "msg_cut".into(),
        tail: transcript::Position {
            mid: newest.into(),
            ordinal: 7,
            digest: None,
        },
        numbers: Some((19, 19)),
        tag_floor: 19,
        checkpoint: None,
        import_may_have_reached_host: false,
        list_info: None,
        after_border: None,
    };
    f.runner.store.cuts.db.with_conn_fenced(|tx| {
        let args = rusqlite::params![intent.destination, newest];
        tx.execute("INSERT INTO harness_runner_message_index (session_ref,mid,ordinal,written_at) VALUES (?1,?2,7,42)", args)?;
        tx.execute("INSERT INTO harness_runner_message_numbers (session_ref,mid,ordinal,low,high) VALUES (?1,?2,7,19,19)", args)?;
        state::unclaim_open_code_tail(tx, &intent, Some(&ready))
    }).unwrap();
    assert!(!f
        .runner
        .message_stored(&intent.destination, newest)
        .unwrap());
    let numbers: (String, i64, i64) = f.runner.store.read(&intent.destination, |tx| tx.tx.query_row(
        "SELECT mid,low,high FROM harness_runner_message_numbers WHERE session_ref=?1 AND ordinal=7",
        [&intent.destination], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
    )).unwrap();
    assert_eq!(numbers, (newest.to_owned(), 19, 19));
}

#[tokio::test]
async fn harness_move_computer_snapshot_preserves_a_viewed_translated_tail() {
    use crate::neutral::views::{Views, WindowBase};
    use cortexkit_compaction_view::rules::Floor;
    use cortexkit_role_compaction::{
        rules::{EditCost, ProviderRules, SignedParts},
        view::{Edit, EditOp, View},
    };

    let (source, _, request) = source(false).await;
    let mut session = source
        .runner
        .session(&request.session_ref)
        .unwrap()
        .unwrap();
    let setup = Setup::source(&session, &request.model).unwrap();
    let intent = Intent::new(Uuid::new_v4(), &session, Direction::ToOpenCode, setup, None).unwrap();
    let reference = &intent.destination;
    session.session = intent.native();
    session.lineage = format!("lin_move_{}", intent.id.simple());
    session.host = None;
    let cut = "msg_cut";
    let tail = "msg_translated_tail";
    let ready = Ready {
        journal: files::Seal::default(),
        list: files::Seal::default(),
        spool: String::new(),
        cut: cut.into(),
        tail: transcript::Position {
            mid: tail.into(),
            ordinal: 2,
            digest: None,
        },
        numbers: Some((19, 19)),
        tag_floor: 19,
        checkpoint: None,
        import_may_have_reached_host: false,
        list_info: None,
        after_border: None,
    };
    let base = WindowBase {
        through: cut.into(),
        ordinal: 1,
        checkpoint: 19,
    };
    let mut native_tail = assistant(
        "anthropic",
        json!([{"type":"text","text":"translated tail"}]),
    );
    native_tail["id"] = json!(tail);
    let mut next = user("first new question");
    next["id"] = json!("msg_next");
    let rows = [Arc::new(native_tail), Arc::new(next)];

    source
        .runner
        .store
        .write(reference, |tx| {
            tx.tx.execute(
                "INSERT INTO runner_move_cut VALUES (?1,?2,'none')",
                rusqlite::params![intent.cut_id(), json!([request.session_ref]).to_string()],
            )?;
            state::begin(tx.tx, &intent, &request)?;
            state::stage(tx.tx, &intent, Phase::Committed, Some(ready.clone()))?;
            Ok(runner_snapshot::stage_translation(
                tx.tx,
                runner_snapshot::Translation {
                    destination: reference,
                    harness: OPENCODE2,
                    session: &session.session,
                    lineage: &session.lineage,
                    last_activity: session.last_activity,
                    moved: Moved {
                        through: cut.into(),
                        checkpoint: 19,
                    },
                    border: None,
                    messages: &[],
                    runs: &[],
                    move_in_tag_floor: None,
                    newest: tail,
                    ordinal: 2,
                    numbers: ready.numbers,
                },
            ))
        })
        .unwrap()
        .unwrap();
    source
        .runner
        .store
        .write(reference, |tx| {
            tx.put_session(&session, source.runner.now())?;
            Ok(runner_snapshot::take_pending(tx.tx, reference))
        })
        .unwrap()
        .unwrap();

    let entries = source
        .runner
        .map_rows(reference, &session, &rows, Some(&base))
        .await
        .unwrap();
    let install = |mut views: Views, entries: &[cortexkit_role_compaction::read::Entry]| {
        views
            .install_moved(
                View::seal(
                    1,
                    vec![Edit::new(
                        1,
                        EditOp::Cut {
                            through: cut.into(),
                        },
                    )],
                ),
                19,
                entries,
                Some(&base),
                &ProviderRules::new(SignedParts::None, EditCost::Suffix),
                Floor::none(),
            )
            .unwrap();
        assert!(views.applied.is_some());
        views
    };
    let before_first = source
        .runner
        .store
        .read(reference, |tx| {
            Ok(runner_snapshot::snapshot(tx.tx, reference))
        })
        .unwrap()
        .unwrap();
    let views = source
        .runner
        .compaction()
        .unwrap()
        .sessions
        .views(reference)
        .unwrap();
    let views = install((*views).clone(), &entries);
    let after_first = source
        .runner
        .store
        .write(reference, |tx| {
            tx.tx.execute(
                "UPDATE runner_compaction_session SET views=?2 WHERE session_ref=?1",
                rusqlite::params![reference, serde_json::to_string(&views).unwrap()],
            )?;
            Ok(runner_snapshot::snapshot(tx.tx, reference))
        })
        .unwrap()
        .unwrap();

    let identity = |entries: &[cortexkit_role_compaction::read::Entry]| {
        entries
            .iter()
            .map(|entry| {
                (
                    entry.mid.clone(),
                    entry.ordinal,
                    entry.digest.clone(),
                    entry.parts[0].tag,
                )
            })
            .collect::<Vec<_>>()
    };
    assert_eq!(entries[0].parts[0].tag, Some(19));
    assert_eq!(entries[1].parts[0].tag, Some(20));
    for (first_installed, bytes) in [(false, before_first), (true, after_first)] {
        let receiver = fixture();
        assert_eq!(
            serde_json::from_slice::<Value>(&bytes).unwrap()["version"],
            2
        );
        receiver
            .runner
            .store
            .write(reference, |tx| Ok(runner_snapshot::apply(tx.tx, &bytes)))
            .unwrap()
            .unwrap();
        receiver
            .runner
            .store
            .write(reference, |tx| {
                tx.put_session(&session, receiver.runner.now())?;
                Ok(runner_snapshot::take_pending(tx.tx, reference))
            })
            .unwrap()
            .unwrap();
        let received_views = receiver
            .runner
            .compaction()
            .unwrap()
            .sessions
            .views(reference)
            .unwrap();
        assert_eq!(received_views.applied.is_some(), first_installed);
        assert_eq!(received_views.translated_seed, views.translated_seed);
        assert!(!receiver
            .store
            .with_read(|tx| state::owns_cut(tx, &intent.cut_id()))
            .unwrap());
        let received = receiver
            .runner
            .map_rows(reference, &session, &rows, Some(&base))
            .await
            .unwrap();
        if !first_installed {
            install((*received_views).clone(), &received);
        }
        assert_eq!(
            identity(&received),
            identity(&entries),
            "the portable state changed the tail's digest or numbering"
        );
    }
}

#[tokio::test]
async fn harness_move_number_seed_refusal_names_direction_and_counts_only() {
    use crate::neutral::views::{TranslatedSeed, Views, WindowBase};

    for (direction, label) in [
        (Direction::ToClaude, "OpenCode 2 to Claude Code"),
        (Direction::ToOpenCode, "Claude Code to OpenCode 2"),
    ] {
        let (f, _, request) = source(false).await;
        let reference = &request.session_ref;
        let mut session = f.runner.session(reference).unwrap().unwrap();
        session.harness = direction.target().into();
        session.lineage = "lin_move_synthetic".into();
        let mut views = Views::seeded_move(Moved {
            through: "synthetic-cut".into(),
            checkpoint: 19,
        });
        views.translated_seed = Some(TranslatedSeed {
            cut: "synthetic-cut".into(),
            tail_mid: "synthetic-tail".into(),
            tail_ordinal: 2,
            numbers: Some((18, 19)),
            tag_floor: 19,
        });
        f.runner
            .store
            .write(reference, |tx| {
                tx.tx.execute(
                    "INSERT INTO runner_compaction_session VALUES (?1,?2,'{}','{}')
            ON CONFLICT(session_ref) DO UPDATE SET views=excluded.views",
                    rusqlite::params![reference, serde_json::to_string(&views).unwrap()],
                )
            })
            .unwrap();
        let content = json!([{"type":"text","text":"synthetic private tail"}]);
        let mut native = assistant("anthropic", content);
        native["id"] = json!("synthetic-tail");
        let base = WindowBase {
            through: "synthetic-cut".into(),
            ordinal: 1,
            checkpoint: 19,
        };
        let entry = crate::neutral::opencode2::entry(0, &native, 2, &Default::default())
            .unwrap()
            .unwrap();
        let refusal = f
            .runner
            .seed_moved_tail_numbers(reference, &session, &mut [entry], Some(&base))
            .unwrap_err();
        assert_eq!(
            refusal.message,
            format!("{label} move tail has 1 numbered parts; source seed expects 2")
        );
    }
}

#[tokio::test]
async fn harness_move_reverse_sends_text_only_failures_once_without_an_empty_content_array() {
    let mut rows = Vec::new();
    for (id, content) in [
        ("a", json!("missing")),
        ("b", json!([{"type":"text","text":"missing"}])),
    ] {
        rows.push(claude_call(id));
        rows.push(Some(claude_message(
            "user",
            json!([{"type":"tool_result","tool_use_id":id,"is_error":true,"content":content}]),
        )));
    }
    rows.push(Some(claude_message(
        "assistant",
        json!([{"type":"text","text":"done"}]),
    )));
    for broca in [true, false] {
        let (_, export) = map_reverse_for(&rows, broca).await;
        let tools: Vec<_> = export["messages"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|m| m["content"][0]["type"] == "tool")
            .collect();
        assert_eq!(tools.len(), 2);
        let mut expected = json!({"status":"error","input":{"text":"hi"},"error":{"type":"tool.error","message":"missing"}});
        if broca {
            expected["content"] = json!([]);
        }
        for tool in tools {
            assert_eq!(tool["content"][0]["state"], expected);
        }
    }
}

#[tokio::test]
async fn harness_move_reverse_merges_tool_results_but_keeps_the_person_in_a_user_row() {
    let result = |id| json!({"type":"tool_result","tool_use_id":id,"content":"result"});
    let (list, import) = map_reverse(&[
        claude_call("toolu_one"),
        None,
        Some(claude_message("user", json!([result("toolu_one")]))),
        claude_call("toolu_two"),
        Some(claude_message(
            "user",
            json!([result("toolu_two"), {"type":"text","text":"mid-turn words"}]),
        )),
        Some(claude_message(
            "assistant",
            json!([{"type":"text","text":"answer"}]),
        )),
    ])
    .await;
    let messages = list["messages"].as_array().unwrap();
    assert_eq!(
        messages[1],
        json!({"source_entry":2,"source_mid":"cc-1","mid":"cc-1","entry":null})
    );
    assert_eq!(
        messages[2],
        json!({"source_entry":3,"source_mid":"cc-2","mid":"cc-2","entry":null,"merged_into":1})
    );
    assert_eq!(messages[4]["entry"], 3);
    assert_eq!(messages[4]["source_mid"], "cc-4");
    assert!(messages[4].get("merged_into").is_none());
    let rows = import["messages"].as_array().unwrap();
    assert_eq!(rows.len(), 5);
    for row in &rows[..2] {
        let part = &row["content"][0];
        assert_eq!(part["name"], "echo");
        assert_eq!(
            part["state"],
            json!({"status":"completed","input":{"text":"hi"},"content":[{"type":"text","text":"result"}]})
        );
    }
    assert_eq!(rows[2]["id"], messages[4]["mid"]);
    assert_eq!(rows[2]["type"], "user");
    assert_eq!(rows[2]["text"], "mid-turn words");
    assert!(rows[2].get("files").is_none());
    assert_eq!(rows[3]["type"], "compaction");
    assert_eq!(
        rows[3]["metadata"]["cortexkit_checkpoint"]["through"],
        rows[2]["id"]
    );
}

#[tokio::test]
async fn harness_move_round_trip_keeps_an_errored_tools_image_below_the_cut() {
    let inline =
        json!({"type":"image","mime":"image/png","data":"YQ==","source":{"type":"inline"}});
    let mut error = tool();
    error["state"]["status"] = json!("error");
    error["state"]["error"] = json!({"type":"tool.error","message":"synthetic failure"});
    error["state"]["content"] = json!([{"type":"text","text":"synthetic failure"}, inline]);
    let (translated, bytes) = map(&[
        user("question"),
        assistant("anthropic", json!([error])),
        assistant("anthropic", json!([{"type":"text","text":"newest"}])),
    ]);
    let mut file = tempfile::NamedTempFile::new().unwrap();
    file.write_all(&bytes).unwrap();
    let mut journal = Journal::new(file.path());
    journal.refresh().unwrap();
    let entries = journal.entries(true).unwrap();
    let ids: Vec<_> = entries.iter().map(|entry| entry.mid.as_str()).collect();
    let bodies = journal.transcript_rows(true, &ids).unwrap();
    let (result_entry, result) = entries
        .iter()
        .enumerate()
        .find_map(|(index, entry)| {
            bodies[&entry.mid]["message"]["content"]
                .as_array()?
                .iter()
                .find(|block| block["type"] == "tool_result")
                .map(|block| (index as u64 + 1, block))
        })
        .unwrap();
    assert!(result_entry <= translated.cut.unwrap().ordinal);
    assert_eq!(result["is_error"], true);
    assert_eq!(
        result["content"],
        json!([
            {"type":"text","text":"synthetic failure"},
            {"type":"image","source":{"type":"base64","media_type":"image/png","data":"YQ=="}},
        ])
    );

    let inputs: Vec<_> = ids.iter().map(|id| Some(bodies[*id].clone())).collect();
    let (_, import) = map_reverse(&inputs).await;
    let rows = import["messages"].as_array().unwrap();
    let boundary = rows
        .iter()
        .position(|row| row["type"] == "compaction")
        .unwrap();
    let state = rows[..boundary]
        .iter()
        .find_map(|row| {
            row["content"]
                .as_array()?
                .iter()
                .find(|block| block["type"] == "tool")
                .map(|tool| &tool["state"])
        })
        .unwrap();
    assert_eq!(state["status"], "error");
    assert_eq!(state["error"]["message"], "synthetic failure");
    assert_eq!(
        state["content"],
        json!([{
            "type":"file","mime":"image/png","uri":"data:image/png;base64,YQ==",
        }])
    );
}

#[tokio::test]
async fn harness_move_reverse_keeps_native_media_and_signed_thinking_and_names_repeats() {
    let answer = Some(claude_message(
        "assistant",
        json!([
            {"type":"thinking","thinking":"signed thought","signature":"sig"},
            {"type":"thinking","thinking":"not carried"},
            {"type":"text","text":"same answer"}
        ]),
    ));
    let user = Some(claude_message(
        "user",
        json!([
            {"type":"image","source":{"type":"base64","media_type":"image/png","data":"YQ=="}},
            {"type":"document","source":{"type":"base64","media_type":"application/pdf","data":"Yg=="}}
        ]),
    ));
    let effort = Some(claude_message(
        "system",
        json!([{"type":"effort","effort":"high"}]),
    ));
    let (list, import) = map_reverse(&[user, answer.clone(), effort, answer]).await;
    let messages = list["messages"].as_array().unwrap();
    let rows = import["messages"].as_array().unwrap();
    assert_eq!(
        rows[0]["files"],
        json!([{"mime":"image/png","data":"YQ==","source":{"type":"inline"}},{"mime":"application/pdf","data":"Yg==","source":{"type":"inline"}}])
    );
    assert_eq!(rows[1]["content"][0]["type"], "reasoning");
    assert_eq!(rows[1]["content"][0]["native"], json!({"signature":"sig"}));
    assert_eq!(
        rows[1]["content"][1],
        json!({"type":"text","text":"same answer"})
    );
    assert!(!import.to_string().contains("not carried"));
    assert_eq!(messages[2]["entry"], Value::Null);
    assert_eq!(messages[3]["entry"], 3);
    let expected = format!("{}_1", rows[1]["id"].as_str().unwrap());
    assert_eq!(list["newest"]["mid"], expected);
    let tail = crate::neutral::opencode2::entry(0, &rows[3], 3, &Default::default())
        .unwrap()
        .unwrap();
    let mut mapped = [tail];
    crate::neutral::number(41, &mut mapped);
    assert_eq!(list["newest"]["digest"], json!(mapped[0].digest));
}

#[tokio::test]
async fn harness_move_stages_claude_import_under_the_given_route_name() {
    let (f, _, mut request) = source(false).await;
    let name = "00000000-0000-4000-8000-0000000000aa";
    request.session_name = Some(name.into());
    let reference = route_session_ref(claude_code::HARNESS, name);
    let root = f._dir.path();
    f.runner.set_harness_move_root(root.to_path_buf());
    let views = crate::moved_view::folder(root);
    std::fs::create_dir(&views).unwrap();
    let view = views.join(format!("{name}.json"));
    std::fs::write(&view, b"waiting view is not translation input").unwrap();
    let old_native = root.join("claude-code/sessions").join(name);
    std::fs::create_dir_all(&old_native).unwrap();
    let old_file = old_native.join("untouched");
    std::fs::write(&old_file, b"old native session folder").unwrap();

    let (head, intent, _, _) = f
        .runner
        .freeze_translation(Direction::ToClaude, &request)
        .unwrap();
    let files = Files::new(root, &intent, hosts());
    let ready = f
        .runner
        .stage_translation(&files, &head, &request.session_ref, &intent)
        .await
        .unwrap();
    f.runner
        .publish_translation(&head, &files, &intent, &ready)
        .await
        .unwrap();

    let reply = intent.answer(&files);
    assert_eq!(reply["session_id_new"], name);
    assert_eq!(reply["session_ref_new"], reference);
    let native = reply["native_session_id"].as_str().unwrap();
    assert!(Uuid::parse_str(native).is_ok());
    assert_ne!(native, name);
    assert!(!files.file.unwrap().starts_with(&old_native));
    let list: Value = serde_json::from_slice(&std::fs::read(files.list).unwrap()).unwrap();
    assert_eq!(
        list["session"],
        json!({
            "runner": crate::MODULE_ID, "harness": "claude-code", "session": name,
        })
    );
    assert_eq!(
        std::fs::read(view).unwrap(),
        b"waiting view is not translation input"
    );
    assert_eq!(
        std::fs::read(old_file).unwrap(),
        b"old native session folder"
    );
    f.runner
        .store
        .read(&reference, |tx| {
            let snapshot: Vec<u8> = tx.tx.query_row(
                "SELECT snapshot FROM harness_runner_pending_import WHERE session_ref=?1",
                [&reference],
                |row| row.get(0),
            )?;
            let snapshot: Value = serde_json::from_slice(&snapshot).unwrap();
            assert_eq!(snapshot["session"]["session"], name);
            let (held, ready) =
                state::admission(tx.tx, claude_code::HARNESS, name, &reference)?.unwrap();
            assert_eq!(held.native(), native);
            assert!(ready.is_some());
            Ok(())
        })
        .unwrap();
}

#[tokio::test]
async fn harness_move_refuses_held_claude_route_names() {
    let (f, _, request) = source(false).await;
    let name = request.session_name.as_deref().unwrap();
    let reference = route_session_ref(claude_code::HARNESS, name);
    let mut record = f.runner.session(&request.session_ref).unwrap().unwrap();
    record.harness = claude_code::HARNESS.into();
    record.session = name.into();
    for pending in [true, false] {
        f.runner.store.write(&reference, |tx| {
            if pending {
                tx.tx.execute("INSERT INTO harness_runner_pending_import (session_ref,snapshot) VALUES (?1,X'7B7D')", [&reference])?;
            } else {
                tx.tx.execute("DELETE FROM harness_runner_pending_import WHERE session_ref=?1", [&reference])?;
                tx.put_session(&record, f.runner.now())?;
            }
            Ok(())
        }).unwrap();
        let Err(refusal) = f.runner.freeze_translation(Direction::ToClaude, &request) else {
            panic!(
                "a destination with {} was accepted",
                if pending { "an import" } else { "a session" }
            );
        };
        assert_eq!(refusal.code, "held");
        assert!(f.runner.store.cuts.gate.check(&request.session_ref).is_ok());
    }
}

#[tokio::test]
async fn harness_move_refuses_a_name_for_opencode_including_in_preview() {
    let (f, _, mut request) = source_in(Direction::ToOpenCode, false).await;
    request.session_name = Some("requested-name".into());
    for dry_run in [false, true] {
        request.dry_run = dry_run;
        let result = serve(
            &f.runner,
            json!({"method": TRANSLATE, "params": request})
                .to_string()
                .as_bytes(),
        )
        .await;
        let refusal = result.unwrap_err();
        assert_eq!(refusal.code, "invalid_params");
        assert_eq!(refusal.message, "OpenCode 2 moves do not take session_name");
        assert!(refusal.detail.is_none());
    }
}

#[tokio::test]
async fn harness_move_requires_a_valid_claude_route_name() {
    let (f, _, mut request) = source(false).await;
    for name in [
        None,
        Some(""),
        Some("one/two"),
        Some("name with spaces"),
        Some("©"),
    ] {
        request.session_name = name.map(str::to_owned);
        let result = serve(
            &f.runner,
            json!({"method": TRANSLATE, "params": request})
                .to_string()
                .as_bytes(),
        )
        .await;
        assert_eq!(result.unwrap_err().code, "invalid_params", "{name:?}");
    }
}

#[tokio::test]
async fn harness_move_request_has_magic_contexts_forward_setup_fields() {
    let (f, _, request) = source(false).await;
    let source = f.runner.session(&request.session_ref).unwrap().unwrap();
    let setup = Setup::source(&source, &request.model).unwrap();
    let (mapped, _) = map(&[
        user("question"),
        assistant("anthropic", json!([{"type":"text","text":"newest"}])),
    ]);
    let target = f
        .runner
        .move_target(Direction::ToClaude, Uuid::nil(), &source, &setup, false)
        .await
        .unwrap();
    let name = request.session_name.unwrap();
    let wire =
        json!(MoveIn::new(&f.runner, &source, target, name.clone(), setup, mapped.list).await);
    let forward: Value = serde_json::from_str(include_str!(
        "../../../../thalamus-harness-runner/src/runner/harness_move/forward.json"
    ))
    .unwrap();
    let keys = |value: &Value| {
        value
            .as_object()
            .unwrap()
            .keys()
            .cloned()
            .collect::<std::collections::BTreeSet<_>>()
    };
    assert_eq!(keys(&wire), keys(&forward));
    assert_eq!(keys(&wire["newest"]), keys(&forward["newest"]));
    assert_eq!(keys(&wire["rules"]), keys(&forward["rules"]));
    assert_eq!(
        wire["session"],
        json!({
            "runner": crate::MODULE_ID, "harness": "claude-code", "session": name,
        })
    );
    assert_eq!(
        wire["model"],
        json!({"provider":"anthropic","model":"claude-haiku-5-5"})
    );
    assert_eq!(wire["preset"], "head");
    assert_eq!(wire["context_window"], 1_000_000);
    assert_eq!(wire["output_reserve"], 128_000);
    assert_eq!(wire["rules"]["signed_parts"], "bound");
    assert_eq!(wire["rules"]["history_edit_cost"], "suffix");
}

#[tokio::test]
async fn harness_move_preview_reports_disabled_targets_in_both_directions() {
    use crate::runner::store::entries::{EntryInput, SourceCheckpoint};

    for direction in [Direction::ToClaude, Direction::ToOpenCode] {
        let (f, _, mut request) = source_in(direction, false).await;
        f.runner.set_harness_move_root(f._dir.path().to_path_buf());
        if direction == Direction::ToOpenCode {
            let (_, bytes) = map(&[
                user("question"),
                assistant("anthropic", json!([{"type":"text","text":"newest"}])),
            ]);
            let path = f._dir.path().join("parked-source.jsonl");
            std::fs::write(&path, bytes).unwrap();
            let mut journal = Journal::new(&path);
            journal.refresh().unwrap();
            let entries = journal.entries(true).unwrap();
            let ids: Vec<_> = entries.iter().map(|entry| entry.mid.as_str()).collect();
            let bodies = journal.transcript_rows(true, &ids).unwrap();
            let raw: Vec<_> = ids.iter().map(|id| bodies[*id].to_string()).collect();
            let input: Vec<_> = entries
                .iter()
                .zip(&raw)
                .map(|(entry, raw)| EntryInput {
                    mid: &entry.mid,
                    raw,
                    written_at: 1,
                    role: bodies[&entry.mid]["message"]["role"].as_str().unwrap(),
                    parent_mid: None,
                    origin: "host",
                    host_semantic_digest: "test",
                    entry_digest: "test",
                    run_id: None,
                    delivered_as: None,
                    anchor_mid: None,
                    tag_rendered: false,
                })
                .collect();
            let mut source = f.runner.session(&request.session_ref).unwrap().unwrap();
            source.host = None;
            source.lineage = "synthetic_parked_line".into();
            source.content = Some(
                crate::runner::store::harness_content::ContentLocator::ClaudeCode {
                    file: path,
                    session: Uuid::nil().to_string(),
                },
            );
            f.runner
                .store
                .write(&request.session_ref, |tx| {
                    tx.put_session(&source, f.runner.now())?;
                    tx.create_lineage(&source.lineage)?;
                    tx.append_entries_as(
                        crate::compaction::ANTHROPIC_SERIALIZER_PROFILE,
                        &source.lineage,
                        &input,
                        SourceCheckpoint::default(),
                    )?;
                    Ok(())
                })
                .unwrap();
            request.through_mid = Some(entries.last().unwrap().mid.clone());
        }
        request.dry_run = true;
        let name = request.session_name.clone();
        let reply = f.runner.translate(request).await.unwrap();
        assert_eq!(reply["would_refuse"], json!(disabled_target(direction)));
        let list: Value =
            serde_json::from_slice(&std::fs::read(reply["move_list"].as_str().unwrap()).unwrap())
                .unwrap();
        assert!(list["newest"].is_object());
        assert!(list["messages"].is_array());
        if let Some(name) = name {
            assert_eq!(list["session"]["session"], name);
        }
        assert_eq!(
            list.get("context_window").is_some(),
            direction == Direction::ToClaude
        );
        assert_eq!(
            list.get("output_reserve").is_some(),
            direction == Direction::ToClaude
        );
    }
}

#[tokio::test]
async fn harness_move_preview_files_expire_and_do_not_survive_restart() {
    use std::{
        fs,
        time::{Duration, SystemTime},
    };

    let (mut f, _, mut request) = source(false).await;
    let root = f._dir.path().to_path_buf();
    f.runner.set_harness_move_root(root.clone());
    request.dry_run = true;
    let preview = f.runner.translate(request).await.unwrap();
    let path = PathBuf::from(preview["move_list"].as_str().unwrap());
    let older = path.with_file_name("synthetic-old.json");
    fs::copy(&path, &older).unwrap();
    fs::File::options()
        .write(true)
        .open(&older)
        .unwrap()
        .set_times(
            fs::FileTimes::new().set_modified(SystemTime::now() - Duration::from_secs(86_401)),
        )
        .unwrap();
    f.runner.expire_harness_move_previews();
    assert!(!older.exists());
    assert!(path.exists());
    let stale = root
        .join("harness-moves")
        .join(Direction::ToOpenCode.native(Uuid::new_v4()))
        .join(".harness-move-spool");
    fs::create_dir_all(stale.parent().unwrap()).unwrap();
    fs::write(&stale, b"stale private spool").unwrap();
    f.restart();
    f.runner.set_harness_move_root(root);
    assert!(!path.exists());
    assert!(!stale.exists());
}

#[tokio::test]
async fn harness_move_refuses_an_active_run_without_freezing() {
    let (f, _, request) = source(true).await;
    let refusal = f
        .runner
        .freeze_translation(Direction::ToClaude, &request)
        .err()
        .unwrap();
    record_refusal("run_active", &refusal);
    assert!(refusal.detail.unwrap()["run_id"].is_string());
    assert!(f.runner.store.cuts.gate.check(&request.session_ref).is_ok());
}

#[tokio::test]
async fn harness_move_refuses_a_pending_send_without_freezing() {
    let (f, _, request) = source(false).await;
    f.runner
        .store
        .write(&request.session_ref, |tx| {
            let mut sends: Vec<SendRecord> = tx.sends()?;
            let mut send = sends.pop().expect("the test sent one prompt");
            send.state = SendState::Accepted;
            send.delivered = None;
            tx.put_send(&send.send_id, &send)
        })
        .unwrap();
    let refusal = f
        .runner
        .freeze_translation(Direction::ToClaude, &request)
        .err()
        .unwrap();
    record_refusal("send_queued", &refusal);
    assert!(f.runner.store.cuts.gate.check(&request.session_ref).is_ok());
}

#[tokio::test]
async fn harness_move_refuses_and_names_a_message_newer_than_wrap_up() {
    let (f, _, mut request) = source(false).await;
    let actual = request.through_mid.replace("msg_earlier".into()).unwrap();
    let refusal = f
        .runner
        .freeze_translation(Direction::ToClaude, &request)
        .err()
        .unwrap();
    assert_eq!(refusal.detail.as_ref().unwrap()["newest_mid"], actual);
    record_refusal("harness_move_newer_message", &refusal);
    assert!(f.runner.store.cuts.gate.check(&request.session_ref).is_ok());
}

#[tokio::test]
async fn harness_move_cut_is_not_an_agent_data_cut() {
    use cortexkit_role_agent_data::{errors::RefusalCode, request::Request};

    for (direction, committed) in [
        (Direction::ToClaude, false),
        (Direction::ToOpenCode, false),
        (Direction::ToOpenCode, true),
    ] {
        let (mut f, _, request) = source_in(direction, false).await;
        // Bring the stand-in's synthetic records through ordinary startup maintenance
        // before taking the cut, so the subsequent restart opens an already settled store.
        f.restart();
        let (head, intent, _, _) = f
            .runner
            .freeze_translation(direction, &request)
            .unwrap_or_else(|refusal| panic!("{refusal:?}"));
        let mut destination = head.session.clone();
        destination.harness = direction.target().into();
        destination.session = intent.route_name();
        destination.lineage = format!("lin_move_{}", intent.id.simple());
        destination.host = None;
        f.runner.store.write(&intent.destination, |tx| {
            if committed {
                tx.put_session(&destination, f.runner.now())?;
                state::stage(tx.tx, &intent, Phase::Committed, None)?;
            } else {
                tx.tx.execute("INSERT INTO harness_runner_pending_import (session_ref,snapshot) VALUES (?1,X'7B7D')", [&intent.destination])?;
                state::stage(tx.tx, &intent, Phase::Pending, None)?;
            }
            Ok(())
        }).unwrap();
        let kind = crate::agent_data::REF_KINDS
            .iter()
            .find(|(harness, _)| Some(*harness) == direction.source())
            .unwrap()
            .1;
        let check_destination = |f: &Fixture| {
            f.runner
                .store
                .read(&intent.destination, |tx| {
                    tx.tx.query_row(
                        "SELECT (SELECT record FROM harness_runner_session WHERE session_ref=?1),
                        (SELECT snapshot FROM harness_runner_pending_import WHERE session_ref=?1)",
                        [&intent.destination],
                        |row| {
                            Ok((
                                row.get::<_, Option<String>>(0)?,
                                row.get::<_, Option<Vec<u8>>>(1)?,
                            ))
                        },
                    )
                })
                .unwrap()
        };
        let original = check_destination(&f);
        for restart in [false, true] {
            if restart {
                f.restart();
            }
            for operation in ["agent_data.prepare", "agent_data.abort"] {
                let cut = Request::decode(
                    operation,
                    &json!({
                        "cutId": intent.cut_id(),
                        "refs": [Ref::new(kind, request.session_ref.as_str())],
                    }),
                )
                .unwrap();
                let refusal = f.runner.agent_data(cut).await.unwrap_err();
                assert_eq!(
                    refusal.code,
                    RefusalCode::IdReused,
                    "{operation} {kind} committed={committed} restarted={restart}: {refusal:?}"
                );
                assert_eq!(
                    f.runner
                        .store
                        .cuts
                        .gate
                        .check(&request.session_ref)
                        .unwrap_err()
                        .code(),
                    "session_moving"
                );
                assert_eq!(check_destination(&f), original);
            }
        }
    }
}

#[tokio::test]
async fn harness_move_refuses_a_same_harness_move() {
    let (f, _, mut request) = source(false).await;
    request.to = "opencode2".into();
    request.session_name = None;
    request.dry_run = true;
    let root = tempfile::tempdir().unwrap();
    f.runner.set_harness_move_root(root.path().to_path_buf());
    let refusal = Box::pin(f.runner.translate(request)).await.unwrap_err();
    record_refusal("harness_move_not_supported", &refusal);
}

#[tokio::test]
async fn harness_move_refuses_a_non_anthropic_target() {
    let (f, _, mut request) = source(false).await;
    request.model.provider = "other-provider".into();
    let refusal = Box::pin(f.runner.translate(request)).await.unwrap_err();
    assert_eq!(refusal.detail.as_ref().unwrap()["field"], "model");
    record_refusal("invalid_params", &refusal);
}

#[tokio::test]
async fn harness_move_refuses_newest_tool_results_or_a_merged_tail() {
    let (f, _, request) = source(false).await;
    let mut head = f
        .runner
        .store
        .snapshot(&request.session_ref, |tx| {
            Head::read(tx, Direction::ToClaude)
        })
        .unwrap()
        .unwrap();
    head.newest = Some("oc-2".into());
    let (mapped, _) = map(&[user("question"), assistant("anthropic", json!([tool()]))]);
    record_refusal(
        "harness_move_newest_has_tools",
        &head.tail_refusal(&mapped).unwrap(),
    );
    let (mapped, _) = map(&[user("first"), user("merged second")]);
    record_refusal(
        "harness_move_newest_not_standalone",
        &head.tail_refusal(&mapped).unwrap(),
    );
}

fn read_attachment(mime: &str, bytes: Option<&str>, expected: Value) {
    let mut message = user("old attachment");
    let mut file = json!({"mime":mime,"name":"synthetic.bin"});
    if let Some(data) = bytes {
        file["data"] = json!(data);
    }
    message["files"] = json!([file]);
    let (mapped, bytes) = map(&[
        message,
        assistant("anthropic", json!([{"type":"text","text":"newest"}])),
    ]);
    let mut file = tempfile::NamedTempFile::new().unwrap();
    file.write_all(&bytes).unwrap();
    let mut journal = Journal::new(file.path());
    journal.refresh().unwrap();
    let old = &mapped.cut.unwrap().mid;
    let page = journal.transcript_rows(true, &[old]).unwrap();
    assert_eq!(page[old]["message"]["content"][1], expected);
}

#[test]
fn harness_move_journal_pages_inline_pdf_documents() {
    read_attachment(
        "application/pdf",
        Some("JVBERg=="),
        json!({"type":"document","source":{"type":"base64","media_type":"application/pdf","data":"JVBERg=="}}),
    );
}

#[test]
fn harness_move_journal_pages_inline_text_documents() {
    read_attachment(
        "text/plain",
        Some("aGk="),
        json!({"type":"document","source":{"type":"text","media_type":"text/plain","data":"hi"}}),
    );
}

#[test]
fn harness_move_journal_pages_references_without_reading_them() {
    read_attachment(
        "application/pdf",
        None,
        json!({"type":"text","text":"[file not carried: synthetic.bin (application/pdf)]"}),
    );
}

#[test]
fn harness_move_journal_pages_placeholders_for_other_mime_types() {
    read_attachment(
        "application/octet-stream",
        Some("AA=="),
        json!({"type":"text","text":"[file not carried: synthetic.bin (application/octet-stream)]"}),
    );
}

#[tokio::test]
async fn harness_move_refuses_a_standalone_newest_user_entry() {
    let (f, _, request) = source(false).await;
    let mut head = f
        .runner
        .store
        .snapshot(&request.session_ref, |tx| {
            Head::read(tx, Direction::ToClaude)
        })
        .unwrap()
        .unwrap();
    head.newest = Some("oc-2".into());
    let message = user("newest user prompt");
    let (mapped, _) = map(&[
        assistant("anthropic", json!([{"type":"text","text":"first"}])),
        message,
    ]);
    let refusal = head.tail_refusal(&mapped).unwrap();
    assert_eq!(refusal.code, "harness_move_newest_not_standalone");
}
