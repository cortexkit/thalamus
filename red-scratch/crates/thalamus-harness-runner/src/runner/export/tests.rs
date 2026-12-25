//! Tests of `session.export`: the import folder, the staged file, the side file's rows,
//! the tag floor and the refusals, on the runner's OpenCode 2 stand-in host.
use super::*;
use crate::runner::stand_in::{fixture, owner, Fixture};
use test_folder::written;

/// A send record as the runner stores one, from its JSON members.
fn send_record(members: Value) -> SendRecord {
    let mut record = json!({
        "send_id": "[\"prefrontal-core\",\"s\"]",
        "sender": "prefrontal-core",
        "lineage": "line",
        "fields": {},
        "delivery": "queue",
        "run_id": "run",
        "delivery_id": "llmr:d",
        "state": "accepted",
        "first": false,
        "accepted_at": 1,
    });
    for (name, value) in members.as_object().unwrap() {
        record[name] = value.clone();
    }
    serde_json::from_value(record).unwrap()
}

/// An ordered send's members, landed as `landed_as`.
fn ordered(sender: &str, landed_as: Option<&str>, template: Option<&str>) -> Value {
    json!({"modes": ["tool_result", "steer", "idle_start"], "sender": sender,
        "dedupe_key": null, "expires_at_ms": null, "landed_as": landed_as, "template": template})
}

/// A ride's landing record: the send rode call `call` of message `mid`.
fn landing(mid: &str, call_key: &str, text: &str) -> Value {
    json!({"mid": mid, "part": 1, "call_key": call_key, "rendered": format!("\n\n{text}"),
        "entry_mid": "thalamus-send-x", "entry": "{}", "at": 5})
}

/// The rows for `sends` on line `line`, every send's message written as `m-<send id>`
/// and every message held but `gone`.
fn rows(harness: &str, sends: &[SendRecord], gone: &str) -> Vec<Value> {
    let keys = super::super::call_identity::CallKeys::native("ses");
    side_rows(
        |landing| {
            super::super::notices::served_call(&keys, &|_| Ok(None), harness, landing)
                .unwrap()
                .key
        },
        "line",
        sends,
        |send| Some(format!("m-{}", super::super::notices::wire_send_id(send))),
        |mid| mid != gone,
    )
}

#[test]
fn the_import_folder_is_broca_s_under_the_data_home() {
    let temp = crate::tests::module_data_dir();
    let root = temp.path().canonicalize().unwrap();
    let home = temp.path().join("new-data-home");
    assert_eq!(
        import_folder_in(&home).unwrap(),
        root.join("new-data-home/cortexkit/broca/import-sources")
    );
    assert!(
        !home.exists(),
        "finding the import folder must not create it"
    );
    // A relative home would put the file where Broca never looks.
    assert!(import_folder_in(Path::new("relative/share")).is_err());
}

#[cfg(unix)]
#[test]
fn the_broca_move_spool_resolves_the_data_home_but_not_its_descendants() {
    use crate::runner::harness_move::spool::Spool;
    use std::{fs, os::unix::fs::symlink};

    let temp = crate::tests::module_data_dir();
    let volume = temp.path().join("volume");
    fs::create_dir(&volume).unwrap();
    let alias = temp.path().join("alias");
    symlink(&volume, &alias).unwrap();
    let home = alias.join("data");
    let folder = import_folder_in(&home).unwrap();
    assert_eq!(folder, volume.join("data/cortexkit/broca/import-sources"));
    ensure_folder(&folder).unwrap();
    assert_eq!(
        Spool::temporary(&folder).unwrap().message_count().unwrap(),
        0
    );

    let outside = temp.path().join("outside");
    fs::create_dir(&outside).unwrap();
    fs::remove_dir(&folder).unwrap();
    symlink(&outside, &folder).unwrap();
    assert_eq!(import_folder_in(&home).unwrap(), folder);
    assert!(Spool::temporary(&folder).is_err());
    assert_eq!(fs::read_dir(outside).unwrap().count(), 0);
}

#[test]
fn a_missing_import_folder_is_created_owner_only() {
    let dir = tempfile::tempdir().unwrap();
    let folder = dir.path().join("cortexkit/broca/import-sources");
    ensure_folder(&folder).unwrap();
    assert!(folder.is_dir());
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = std::fs::metadata(&folder).unwrap().permissions().mode();
        assert_eq!(mode & 0o777, 0o700, "{mode:o}");
    }
}

#[test]
fn a_staged_file_is_owner_only_hashed_and_gone_unless_published() {
    let dir = crate::tests::module_data_dir();
    let entries = || std::fs::read_dir(dir.path()).unwrap().count();
    let mut dropped = ExportFile::stage(dir.path(), "dropped").unwrap();
    dropped.write_all(b"partial").unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = std::fs::metadata(&dropped.staged)
            .unwrap()
            .permissions()
            .mode();
        assert_eq!(mode & 0o777, 0o600, "{mode:o}");
    }
    drop(dropped);
    assert_eq!(entries(), 0, "a dropped file is removed");

    let mut kept = ExportFile::stage(dir.path(), "kept").unwrap();
    kept.write_all(b"ab").unwrap();
    kept.write_all(b"c").unwrap();
    let (sha256, bytes) = kept.finish().unwrap();
    // SHA-256 of "abc" (FIPS 180-2's first example).
    assert_eq!(
        sha256,
        "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
    );
    assert_eq!(bytes, 3);
    let to = dir.path().join("kept.json");
    kept.publish(&to).unwrap();
    assert_eq!(std::fs::read(&to).unwrap(), b"abc");
    assert_eq!(entries(), 1, "only the published file is left");
}

#[test]
fn an_export_name_is_unique_and_safe_on_every_file_system() {
    let first = export_name(crate::runner::host::OPENCODE2, "ses_a/b:c");
    let second = export_name(crate::runner::host::OPENCODE2, "ses_a/b:c");
    assert_ne!(first, second);
    assert!(first.starts_with("thalamus-harness-ses_a_b_c-"), "{first}");
    assert!(export_name("pi", "0190-pi").starts_with("thalamus-harness-0190-pi-"));
}

#[test]
fn a_send_waits_only_while_it_is_ordered_and_undelivered() {
    let pending = send_record(json!({"delivery": "", "ordered": ordered("mc", None, None)}));
    assert!(waiting(&pending));
    let steer_unconfirmed =
        send_record(json!({"delivery": "steer", "ordered": ordered("mc", Some("steer"), None)}));
    assert!(waiting(&steer_unconfirmed));
    let landed = send_record(json!({"delivery": "queue",
        "ordered": ordered("mc", Some("idle_start"), None)}));
    assert!(!waiting(&landed));
    let retracted = send_record(json!({"delivery": "", "state": "retracted",
        "ordered": ordered("mc", None, None)}));
    assert!(!waiting(&retracted));
    // A plain send is followed by its run, not here.
    assert!(!waiting(&send_record(json!({}))));
}

/// Each send that wrote a message is listed by that message, with its sender, its
/// caller's ids, its marks and its template, and how it was delivered: a person's plain
/// or interrupting send as `queue`, a steer as `steer`, an ordered send started at idle as
/// `idle_start`.
#[test]
fn a_message_row_names_its_message_sender_ids_marks_and_template() {
    let sends = [
        send_record(json!({"send_id": "[\"prefrontal-core\",\"one\"]",
            "client_message_id": "c-1"})),
        send_record(json!({"send_id": "[\"prefrontal-core\",\"two\"]", "delivery": "interrupt"})),
        send_record(
            json!({"send_id": "[\"aft\",\"three\"]", "sender": "aft", "delivery": "steer",
            "marks": {"speaks_for": {"agent_id": "agent-7"}}}),
        ),
        send_record(
            json!({"send_id": "[\"magic-context\",\"four\"]", "sender": "magic-context",
            "ordered": ordered("magic-context", Some("idle_start"), Some("note")),
            "marks": {"notice": true}}),
        ),
        send_record(
            json!({"send_id": "[\"magic-context\",\"five\"]", "sender": "magic-context",
            "delivery": "steer", "ordered": ordered("magic-context", Some("steer"), None)}),
        ),
    ];
    assert_eq!(
        rows(crate::runner::host::OPENCODE2, &sends, ""),
        vec![
            json!({"mid": "m-one", "send_id": "one", "client_message_id": "c-1",
                "sender": "prefrontal-core", "delivered_as": "queue"}),
            json!({"mid": "m-two", "send_id": "two", "sender": "prefrontal-core",
                "delivered_as": "queue"}),
            json!({"mid": "m-three", "send_id": "three", "sender": "aft",
                "marks": {"speaks_for": {"agent_id": "agent-7"}}, "delivered_as": "steer"}),
            json!({"mid": "m-four", "send_id": "four", "sender": "magic-context",
                "marks": {"notice": true}, "template": "note", "delivered_as": "idle_start"}),
            json!({"mid": "m-five", "send_id": "five", "sender": "magic-context",
                "delivered_as": "steer"}),
        ]
    );
}

/// A send that rode a tool result has no message: it is listed by the key its carrying
/// call is served under, with exactly the text it carried and its template. A Pi ride
/// record names the call by its id alone, and the key adds the assistant entry.
#[test]
fn a_ride_is_listed_by_its_call_with_the_text_it_carried() {
    let ride = |sender: &str| {
        let mut order = ordered(sender, Some("tool_result"), Some("reminder"));
        order["tool_result"] = landing("m-assistant", "m-assistant/call-1", "Remember\nthis.");
        send_record(
            json!({"send_id": "[\"magic-context\",\"r\"]", "sender": sender,
            "delivery": "tool_result", "ordered": order}),
        )
    };
    assert_eq!(
        rows(crate::runner::host::OPENCODE2, &[ride("magic-context")], ""),
        vec![json!({"call_key": "m-assistant/call-1", "send_id": "r",
            "sender": "magic-context", "template": "reminder", "delivered_as": "tool_result",
            "text": "Remember\nthis."})]
    );
    let mut pi = ride("magic-context");
    pi.ordered
        .as_mut()
        .unwrap()
        .tool_result
        .as_mut()
        .unwrap()
        .call_key = "call-1".into();
    // A Pi ride names the call by the key this module gives it, which names the session.
    assert_eq!(
        rows("pi", &[pi], "")[0]["call_key"],
        "ses/m-assistant/call-1"
    );
}

/// A turn note shows only until the next user message, and an export is taken while the
/// session is idle, so no note is shown again after the move: none is listed.
#[test]
fn a_landed_turn_note_has_no_row() {
    let mut order = ordered("magic-context", Some("turn_system"), Some("note"));
    order["tool_result"] = landing("m-assistant", "m-assistant/call-1", "NOTE 3");
    let note = send_record(json!({"send_id": "[\"magic-context\",\"n\"]",
        "sender": "magic-context", "delivery": "turn_system", "ordered": order}));
    assert!(super::super::turn_notes::is_note(&note));
    assert_eq!(
        rows(crate::runner::host::OPENCODE2, &[note], ""),
        Vec::<Value>::new()
    );
}

/// Only what the export holds is listed: no send of an earlier history line, no send
/// withdrawn before it went out, no row for a message an undo removed, and no ride on a
/// call whose message is gone.
#[test]
fn rows_name_only_what_the_history_still_holds() {
    let mut order = ordered("magic-context", Some("tool_result"), None);
    order["tool_result"] = landing("m-undone", "m-undone/call-1", "late");
    let sends = [
        send_record(json!({"send_id": "[\"prefrontal-core\",\"old\"]", "lineage": "before"})),
        send_record(json!({"send_id": "[\"prefrontal-core\",\"withdrawn\"]",
            "state": "retracted"})),
        send_record(json!({"send_id": "[\"prefrontal-core\",\"undone\"]"})),
        send_record(
            json!({"send_id": "[\"magic-context\",\"rode\"]", "sender": "magic-context",
            "delivery": "tool_result", "ordered": order}),
        ),
        send_record(json!({"send_id": "[\"prefrontal-core\",\"kept\"]"})),
    ];
    let listed = side_rows(
        |landing| landing.call_key.clone(),
        "line",
        &sends,
        |send| Some(format!("m-{}", super::super::notices::wire_send_id(send))),
        |mid| !matches!(mid, "m-undone"),
    );
    assert_eq!(listed.len(), 1, "{listed:?}");
    assert_eq!(listed[0]["mid"], "m-kept");
}

/// The binding of the owner on OpenCode 2 session `session`.
fn bound(session: &str) -> Binding {
    let mut binding = owner();
    binding.identity = BindIdentity::new(crate::runner::host::OPENCODE2, session);
    binding
}

async fn export(f: &Fixture, binding: &Binding) -> Result<Value, Refusal> {
    f.call(
        binding,
        SESSION_EXPORT,
        json!({"session_ref": binding.session_ref().unwrap()}),
    )
    .await
}

fn condition(refusal: &Refusal) -> &str {
    refusal.detail.as_ref().unwrap()["condition"]
        .as_str()
        .unwrap()
}

/// A session with one finished turn, held and idle.
pub async fn idle_session(f: &Fixture, binding: &Binding) {
    f.call(
        binding,
        "session.send",
        super::super::tests::send("hello", "first"),
    )
    .await
    .unwrap();
    f.handover_finished(&binding.session_ref().unwrap()).await;
    f.host.answer(&f.host.only(), "hi");
    f.observe(&binding.session_ref().unwrap()).await;
}

#[tokio::test]
async fn only_the_owner_exports_and_only_the_route_s_own_session() {
    let f = fixture();
    let binding = bound("export-owner");
    idle_session(&f, &binding).await;
    let mut stranger = super::super::stand_in::binding_as("aft");
    stranger.identity = binding.identity.clone();
    let refusal = export(&f, &stranger).await.unwrap_err();
    assert_eq!(refusal.code, errors::SCOPE_OWNER_MISMATCH, "{refusal:?}");
    let refusal = f
        .call(&binding, SESSION_EXPORT, json!({"session_ref": "another"}))
        .await
        .unwrap_err();
    assert_eq!(refusal, Refusal::invalid("session_ref"));
    let refusal = f
        .call(&binding, SESSION_EXPORT, json!({}))
        .await
        .unwrap_err();
    assert_eq!(refusal.code, errors::INVALID_PARAMS, "{refusal:?}");
    assert!(written("export-owner").is_empty());
}

#[tokio::test]
async fn a_session_the_runner_doesnt_hold_is_not_held() {
    let f = fixture();
    let refusal = export(&f, &bound("export-none")).await.unwrap_err();
    assert_eq!(
        (refusal.code.as_str(), condition(&refusal)),
        (SESSION_NOT_HELD, "no_session")
    );
}

/// While a turn runs, the export is refused busy, naming the run, and nothing is written.
#[tokio::test]
async fn a_running_turn_refuses_the_export_busy() {
    let f = fixture();
    let binding = bound("export-busy");
    let reply = f
        .call(
            &binding,
            "session.send",
            super::super::tests::send("hello", "first"),
        )
        .await
        .unwrap();
    f.handover_finished(&binding.session_ref().unwrap()).await;
    f.observe(&binding.session_ref().unwrap()).await;
    let refusal = export(&f, &binding).await.unwrap_err();
    assert_eq!(
        (refusal.code.as_str(), condition(&refusal)),
        (SESSION_BUSY, "run_active"),
        "{refusal:?}"
    );
    assert_eq!(refusal.detail.unwrap()["run_id"], reply["run_id"]);
    assert!(written("export-busy").is_empty());
}

/// A send still waiting for its boundary means the owner isn't holding the session: the
/// export is refused, naming the send, and nothing is written.
#[tokio::test]
async fn a_send_waiting_for_its_boundary_refuses_the_export_unheld() {
    let f = fixture();
    let binding = bound("export-unheld");
    idle_session(&f, &binding).await;
    let waiting = f
        .call(
            &binding,
            "session.send",
            json!({"prompt": "later", "send_id": "reminder", "delivery": ["tool_result"]}),
        )
        .await
        .unwrap();
    assert_eq!(waiting["state"], "pending", "{waiting}");
    let refusal = export(&f, &binding).await.unwrap_err();
    assert_eq!(
        (refusal.code.as_str(), condition(&refusal)),
        (SESSION_NOT_HELD, "send_waiting"),
        "{refusal:?}"
    );
    assert_eq!(refusal.detail.unwrap()["send_id"], "reminder");
    assert!(written("export-unheld").is_empty());
}

/// A run whose prompt the host already has is running there, even before a step has
/// confirmed its landing (Pi confirms it only once the turn's entries are written): it
/// refuses the export busy. A run whose prompt still waits in the ledger is on its way to
/// the session: not held.
#[tokio::test]
async fn a_pending_run_is_busy_once_its_prompt_is_with_the_host() {
    let f = fixture();
    let binding = bound("export-pending");
    let key = binding.session_ref().unwrap();
    let reply = f
        .call(
            &binding,
            "session.send",
            super::super::tests::send("hello", "first"),
        )
        .await
        .unwrap();
    f.handover_finished(&binding.session_ref().unwrap()).await;
    f.host.answer(&f.host.only(), "hi");
    f.observe(&key).await;
    let run_id = reply["run_id"].as_str().unwrap().to_owned();
    // The run as it stands before its landing is confirmed; its prompt is with the host.
    let rewind = |delivery_id: Option<&str>| {
        f.runner
            .store
            .write(&key, |tx| {
                let mut run: RunRecord = tx.run(&run_id)?.unwrap();
                run.state = "pending".into();
                tx.put_run(&run_id, &run)?;
                if let Some(delivery_id) = delivery_id {
                    let mut send: SendRecord = tx.send(&run.send_id)?.unwrap();
                    send.delivery_id = delivery_id.into();
                    tx.put_send(&run.send_id, &send)?;
                }
                Ok(())
            })
            .unwrap();
    };
    rewind(None);
    f.handover_finished(&binding.session_ref().unwrap()).await;
    f.observe(&binding.session_ref().unwrap()).await;
    let refusal = export(&f, &binding).await.unwrap_err();
    assert_eq!(
        (refusal.code.as_str(), condition(&refusal)),
        (SESSION_BUSY, "run_active"),
        "{refusal:?}"
    );
    // Its send names a delivery the ledger never handed over.
    rewind(Some("llmr:never-handed"));
    let refusal = export(&f, &binding).await.unwrap_err();
    assert_eq!(
        (refusal.code.as_str(), condition(&refusal)),
        (SESSION_NOT_HELD, "run_pending"),
        "{refusal:?}"
    );
    assert!(written("export-pending").is_empty());
}

/// A held, idle session reaches its host, and a host that can't export refuses
/// `unsupported`, leaving no staged file behind.
#[tokio::test]
async fn a_host_without_an_export_refuses_unsupported_and_leaves_nothing() {
    let f = fixture();
    let binding = bound("export-unsupported");
    idle_session(&f, &binding).await;
    let refusal = export(&f, &binding).await.unwrap_err();
    assert_eq!(refusal.code, UNSUPPORTED, "{refusal:?}");
    assert!(written("export-unsupported").is_empty());
}

/// The tag floor comes from the numbers the runner recorded showing, not from the
/// history as it stands, and a moved head's floor is at least its checkpoint.
#[tokio::test]
async fn the_tag_floor_is_the_highest_number_shown_or_given_or_the_moved_checkpoint() {
    let f = fixture();
    let binding = bound("export-floor");
    idle_session(&f, &binding).await;
    let key = binding.session_ref().unwrap();
    let mut session = f.runner.session(&key).unwrap().unwrap();
    // A plan that names no compaction provider shows no numbers.
    assert_eq!(f.runner.tag_floor(&key, &session).unwrap(), None);
    session.compaction = Some(crate::neutral::session::Item {
        provider: "magic-context".into(),
        preset: "head".into(),
        params: Default::default(),
        composition: Default::default(),
    });
    // Before any request recorded a number, the floor is the highest number the index
    // gives the session's messages: a request that went out without asking the module
    // records nothing, and shows numbers up to its newest message.
    let given = f.runner.store.read(&key, |tx| tx.highest_given()).unwrap();
    assert!(given.is_some_and(|given| given < 498), "{given:?}");
    assert_eq!(f.runner.tag_floor(&key, &session).unwrap(), given);

    let compaction = f.runner.compaction().unwrap();
    let numbers = compaction.sessions.store_for_test();
    // A moved head no request has numbered yet: the checkpoint its provider gave.
    let mut loaded = numbers.load_to_change(&key).unwrap();
    std::sync::Arc::make_mut(&mut loaded.views).moved = Some(crate::neutral::views::Moved {
        through: "m-cut".into(),
        checkpoint: 500,
    });
    numbers.save(&key, &mut loaded).unwrap();
    assert_eq!(f.runner.tag_floor(&key, &session).unwrap(), Some(500));
    let record = |number: u64, mid: &str, at: u64| {
        numbers
            .record_numbers(&key, at, &[(number, mid.to_owned(), "p".to_owned())])
            .unwrap();
    };
    record(498, "m-moved", 10);
    assert_eq!(f.runner.tag_floor(&key, &session).unwrap(), Some(500));
    // Numbers shown above the checkpoint, then an undo: 503 went to a message the undo
    // removed, and 502 was given again. The model saw 503, so it still counts.
    record(501, "m-a", 20);
    record(502, "m-b", 20);
    record(503, "m-undone", 20);
    record(502, "m-again", 30);
    assert_eq!(f.runner.tag_floor(&key, &session).unwrap(), Some(503));
}

/// The published sample (`test-vectors/session-export-v1`), which Broca reads as its
/// fixture, checks against its own files: each answer's digest and count are its
/// export's, its newest message is in the export, and each side-file row has the agreed
/// members.
#[test]
fn the_published_sample_checks_against_its_own_files() {
    let dir = Path::new(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../thalamus-harness-module"
    ))
    .join("test-vectors/session-export-v1");
    for (host, extension) in [("opencode2", "json"), ("pi", "jsonl")] {
        let export = std::fs::read(dir.join(host).join(format!("export.{extension}"))).unwrap();
        let reply: Value =
            serde_json::from_slice(&std::fs::read(dir.join(host).join("reply.json")).unwrap())
                .unwrap();
        assert_eq!(reply["sha256"], hex(&Sha256::digest(&export)), "{host}");
        assert!(reply["tag_floor"].as_u64().is_some(), "{host}: {reply}");
        let ids: Vec<Value> = if host == "opencode2" {
            let export: Value = serde_json::from_slice(&export).unwrap();
            let messages = export["messages"].as_array().unwrap().clone();
            assert_eq!(reply["messages"], json!(messages.len()), "{host}");
            messages.iter().map(|row| row["id"].clone()).collect()
        } else {
            assert_eq!(reply["bytes"], json!(export.len()), "{host}");
            assert_eq!(export.last(), Some(&b'\n'), "{host}");
            export
                .split(|byte| *byte == b'\n')
                .filter(|line| !line.is_empty())
                .map(|line| serde_json::from_slice::<Value>(line).unwrap()["id"].clone())
                .collect()
        };
        assert!(ids.contains(&reply["newest_mid"]), "{host}: {reply}");
        let rows: Vec<Map<String, Value>> = serde_json::from_slice(
            &std::fs::read(dir.join(host).join("export.sends.json")).unwrap(),
        )
        .unwrap();
        assert_eq!(rows.len(), 6, "{host}");
        for row in &rows {
            let by_call = row.contains_key("call_key");
            assert_ne!(by_call, row.contains_key("mid"), "{host}: {row:?}");
            assert_eq!(by_call, row.contains_key("text"), "{host}: {row:?}");
            if let Some(mid) = row.get("mid") {
                assert!(ids.contains(mid), "{host}: {row:?}");
            }
            assert!(
                row["sender"].is_string() && row["send_id"].is_string(),
                "{row:?}"
            );
            assert!(
                matches!(
                    row["delivered_as"].as_str(),
                    Some("queue" | "steer" | "idle_start" | "tool_result")
                ),
                "{row:?}"
            );
            for name in row.keys() {
                assert!(
                    [
                        "mid",
                        "call_key",
                        "send_id",
                        "client_message_id",
                        "sender",
                        "marks",
                        "delivered_as",
                        "template",
                        "text"
                    ]
                    .contains(&name.as_str()),
                    "{host}: {name} in {row:?}"
                );
            }
        }
    }
}

/// The export's admission reads each run's state from its summary, not the run with its
/// calls, and its first walk over the history for call facts runs without the session's
/// lock, which other work on the session waits for. Before, the first snapshot held the
/// lock across that walk and decoded every call of every run (here 30).
#[tokio::test]
async fn the_first_export_walk_holds_no_lock_and_decodes_no_call() {
    let f = fixture();
    let binding = bound("export-unlocked-walk");
    idle_session(&f, &binding).await;
    let key = binding.session_ref().unwrap();
    f.runner
        .store
        .write(&key, |tx| {
            for mut run in tx.runs::<RunRecord>()? {
                for slot in 0..30 {
                    run.calls
                        .push(cortexkit_role_llm_runner::tool_calls::RunToolCall::new(
                            format!("call-{slot}").as_str(),
                            "read",
                            json!({}),
                            "succeeded",
                            0,
                        ));
                }
                tx.put_run(&run.run_id.clone(), &run)?;
            }
            Ok(())
        })
        .unwrap();
    let _ = crate::runner::store::records::take_cost();
    let (refusal, locked) = crate::runner::tests_sweep_cost::count_work_async(
        "export walks under the session lock",
        export(&f, &binding),
    )
    .await;
    let calls = crate::runner::store::records::take_cost().decoded[2];
    // The stand-in host has no export, so the export stops after its first walk.
    assert_eq!(refusal.unwrap_err().code, UNSUPPORTED);
    assert_eq!(
        (locked, calls),
        (0, 0),
        "walks under the lock, calls decoded"
    );
}
