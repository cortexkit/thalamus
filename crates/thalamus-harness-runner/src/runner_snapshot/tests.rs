use super::*;
use crate::runner::store::Tx;
use cortexkit_role_compaction::view::{AppliedView, Edit, EditOp, View};
use cortexkit_role_llm_runner::output_refs::{Descriptor, Resolution, Target};
use cortexkit_role_llm_runner::rich_ui::RichUiStamp;
use rusqlite::Connection;
use serde_json::json;
use sha2::{Digest, Sha256};

const NATIVE: &str = "01943ceb-2d00-7c40-a85f-6cec297e80f7";

fn store() -> Connection {
    let mut conn = crate::store_schema::in_memory(|_| true);
    let tx = conn.transaction().unwrap();
    // As in a store that has erased a session before, like nearly every one in use.
    Tx::detached(&tx, "").install_retention_fences().unwrap();
    tx.commit().unwrap();
    conn
}

fn write_session(tx: &Transaction<'_>, reference: &str, record: &Value) {
    tx.execute(
        "INSERT INTO harness_runner_session VALUES (?1,?2,100)",
        params![reference, record.to_string()],
    )
    .unwrap();
}

fn output_refs(tx: &Transaction<'_>, reference: &str, bytes: &[u8]) -> String {
    let digest = format!("{:x}", Sha256::digest(bytes));
    let target = Target::text("0", bytes.to_vec()).with_tool("call", "read", "provider");
    let mut resolution = Resolution::new();
    let mut ids = ["ref-resolved", "ref-missing"].into_iter();
    resolution.reply(
        "$$tc(1) $$tc(2)",
        &BTreeMap::from([(1, target)]),
        &mut || ids.next().unwrap().into(),
    );
    let descriptor = Descriptor::new("set-id", "reply", "rich-ui/1", &resolution.records);
    Tx::detached(tx, reference)
        .put_output_ref_set(&descriptor, &resolution)
        .unwrap();
    digest
}

fn seed(tx: &Transaction<'_>, harness: &str) -> String {
    let reference = move_sessions::session_ref(crate::MODULE_ID, harness, NATIVE);
    write_session(
        tx,
        &reference,
        &json!({
            "harness":harness, "session":NATIVE, "lineage":"source-line", "lineage_no":5,
            "history_version": 3, "render_seq": 9, "last_activity":100,
            "project_root":"/private/source", "content":{"uri":"source-journal"},
            "host":{"id":"source-host"}, "launch":{"host_text_rules":1,"bootstrap":"source only"},
            "frozen":{"provider":"local-provider"}, "change":{"pending":{"plan_identity":"old-plan"},
              "notes":[{"generation":2,"run_id":"old-run","after":"user","texts":["delivered note"],
                        "form":"turn_system","route":"anthropic","at_ms":5}]}
        }),
    );
    tx.execute("INSERT INTO harness_runner_run VALUES (?1,'old-run',1,?2,'{\"state\":\"completed\"}')",
        params![reference,json!({"rich_ui":{"dialect":"1.0","catalog_digest":"c".repeat(64)},"unportable":"RUN_EXECUTION_SECRET"}).to_string()]).unwrap();
    for sql in [
        "INSERT INTO harness_runner_lineage(session_ref,lineage,entry_count,host_count,last_mid) VALUES (?1,'source-line',4,2,'reply')",
        "INSERT INTO harness_runner_window VALUES (?1,'source-line',2,0,NULL,2)",
        "INSERT INTO harness_runner_history_rewrite VALUES (?1,3,4)",
        "INSERT INTO harness_runner_entry VALUES (?1,'source-line',2,'user',20,'user',NULL,'host','host-digest','entry-digest','old-run','turn',NULL,1,16,'HOST_BODY_SECRET')",
        "INSERT INTO harness_runner_entry VALUES (?1,'source-line',3,'reply',30,'assistant','user','runner','synthetic-digest','synthetic-digest','old-run',NULL,'user',1,23,'{\"text\":\"runner-entry\"}')",
        "INSERT INTO harness_runner_entry_part VALUES (?1,'source-line','user',0,'p0',0,'part-digest')",
        "INSERT INTO harness_runner_entry_fact(session_ref,lineage,ordinal,mid,parts,chars_through,facts) VALUES (?1,'source-line',2,'user','[]',16,'{}')",
        "INSERT INTO harness_runner_entry_media VALUES (?1,'source-line',2,'media-digest','[]','[]')",
        "INSERT INTO harness_runner_message_index VALUES (?1,'before-cut',1,10),(?1,'user',2,20),(?1,'reply',3,30)",
        "INSERT INTO harness_runner_message_numbers VALUES (?1,2,'user',81,81),(?1,3,'reply',83,83)",
        "INSERT INTO harness_runner_window_tag VALUES (?1,'source-line','user','p0',81)",
        "INSERT INTO runner_part_number VALUES (?1,81,20,'user','p0'),(?1,82,25,'undone','p0'),(?1,83,30,'reply','p0')",
        "INSERT INTO runner_part_omission VALUES (?1,'user','p0',1)",
        "INSERT INTO runner_history_floor VALUES (?1,2)",
        "INSERT INTO harness_runner_signed_floor VALUES (?1,'user',2,'tools-digest')",
        "INSERT INTO runner_compaction_progress VALUES (?1,'{\"seq\":0}','{\"ready\":true}','[{\"at_ms\":25}]')",
        "INSERT INTO runner_statement_seq VALUES (?1,800)",
        "INSERT INTO runner_retention VALUES (?1,3,0)",
        "INSERT INTO harness_runner_resealed_replies VALUES (?1)",
        "INSERT INTO harness_runner_call_times VALUES (?1,'reply/call',26,28)",
        "INSERT INTO harness_runner_call VALUES (?1,'old-run',0,'reply',0,'call','cut','{\"cut_cause\":\"incomplete\",\"arguments\":\"CALL_SECRET\"}')",
        "INSERT INTO harness_runner_send VALUES (?1,'send-1',1,'{\"state\":\"accepted\",\"delivered\":{\"as\":\"turn\",\"mid\":\"user\"},\"send_id\":\"send-1\",\"sender\":\"agent-a\",\"marks\":{\"keep\":true},\"delivery_id\":\"delivery-1\"}')",
        "INSERT INTO harness_runner_window_transport VALUES (?1,9,'{}')",
        "INSERT INTO harness_runner_content_source VALUES (?1,'local-harness','source-location')",
        "INSERT INTO harness_runner_payer_awaiting VALUES (?1,'source-response','source-step',42)",
    ] {
        tx.execute(sql, [&reference]).unwrap();
    }
    tx.execute(
        "INSERT INTO harness_delivery(id,session,state,receipt,caller_namespace,caller_id) VALUES ('delivery-1',?1,'landed',?2,'source','id')",
        params![NATIVE, json!({"host_metadata":{"message_id":"user"},"request":{"text":"LEDGER_BODY_SECRET"}}).to_string()],
    ).unwrap();
    let view = View::seal(
        4,
        vec![Edit::new(
            4,
            EditOp::Cut {
                through: "before-cut".into(),
            },
        )],
    );
    let applied = AppliedView::new(4, &view.checksum);
    tx.execute(
        "INSERT INTO runner_reply_view VALUES (?1,'reply',?2)",
        params![reference, serde_json::to_string(&applied).unwrap()],
    )
    .unwrap();
    let views = crate::neutral::views::Views {
        applied: Some(view),
        render_epoch: Some(5),
        moved: Some(crate::neutral::views::Moved {
            through: "before-cut".into(),
            checkpoint: 80,
        }),
        base: Some(crate::neutral::views::WindowBase {
            through: "before-cut".into(),
            ordinal: 1,
            checkpoint: 80,
        }),
        ..Default::default()
    };
    tx.execute(
        "INSERT INTO runner_compaction_session VALUES (?1,?2,'{\"seq\":0}','{}')",
        params![reference, serde_json::to_string(&views).unwrap()],
    )
    .unwrap();
    tx.execute(
        "INSERT INTO harness_runner_moved_message VALUES (?1,'reply',5,'module','sent','typed',?2)",
        params![
            reference,
            json!({"facts":{"sender":"module","send_id":"sent","client_message_id":"typed"}})
                .to_string()
        ],
    )
    .unwrap();
    reference
}

#[test]
fn a_move_collects_only_the_sends_of_its_selected_messages() {
    let assert_sends = |tx: &Connection, reference: &str| {
        let moved = |mids: &[&str]| {
            let mut found = BTreeMap::<String, Vec<Value>>::new();
            display::visit_moved(tx, reference, mids.iter().copied(), |id, value, element| {
                let mut value: Value = serde_json::from_str(&value).unwrap();
                let sends = found.entry(id.to_owned()).or_default();
                if element {
                    sends.push(value);
                } else {
                    sends.append(value.as_array_mut().unwrap());
                }
                Ok(())
            })
            .unwrap();
            found
        };
        let sends = moved(&["before-cut", "reply", "user"]);
        assert_eq!(sends.keys().collect::<Vec<_>>(), &["user"]);
        let [send] = sends["user"].as_slice() else {
            panic!("expected one send: {sends:?}")
        };
        assert_eq!(send["send_id"], "send-1");
        assert_eq!(send["sender"], "agent-a");
        assert_eq!(moved(&["reply"]), BTreeMap::new(), "nothing of another");
    };
    let mut source = store();
    let source = source.transaction().unwrap();
    let reference = seed(&source, crate::runner::host::CLAUDE_CODE);
    for sql in [
        "UPDATE harness_runner_entry SET origin='host' WHERE session_ref=?1 AND mid='reply'",
        "UPDATE harness_runner_run SET summary=json_set(summary,'$.reply_method','text') WHERE session_ref=?1",
    ] {
        source.execute(sql, [&reference]).unwrap();
    }
    assert_sends(&source, &reference);
    let bytes = snapshot(&source, &reference).unwrap();

    let mut receiver = store();
    let target = receiver.transaction().unwrap();
    apply(&target, &bytes).unwrap();
    let record = json!({"harness":"claude-code","session":NATIVE,"lineage":"destination-line"});
    write_session(&target, &reference, &record);
    assert!(take_pending(&target, &reference).unwrap());
    // Whether Claude Code's snapshots carry reply methods is decided elsewhere.
    target
        .execute(
            "INSERT OR IGNORE INTO harness_runner_imported_display VALUES (?1,'reply_method','reply','\"text\"')",
            [&reference],
        )
        .unwrap();
    assert_sends(&target, &reference);
}

#[test]
fn reply_method_snapshot_carries_only_the_source_assistant_fact() {
    use cortexkit_role_llm_runner::reply_method::ReplyMethod;

    let mut source = store();
    let source = source.transaction().unwrap();
    let reference = seed(&source, crate::runner::host::CLAUDE_CODE);
    source
        .execute(
            "UPDATE harness_runner_entry SET origin='host' WHERE session_ref=?1 AND mid='reply'",
            [&reference],
        )
        .unwrap();
    source
        .execute(
            "UPDATE harness_runner_run SET summary=?2 WHERE session_ref=?1 AND run_id='old-run'",
            params![
                reference,
                json!({"state":"completed","reply_method":"say",
            "reply_method_steps":[{"after_ordinal":2,"reply_method":"text"},
                {"after_ordinal":3,"reply_method":null}]})
                .to_string()
            ],
        )
        .unwrap();
    let bytes = snapshot(&source, &reference).unwrap();
    let snapshot = decode(&bytes).unwrap();
    let enabled = crate::runner::reply_method::enabled(crate::runner::host::CLAUDE_CODE);
    let facts = &snapshot.tables["harness_runner_imported_display"].rows;
    let reply_methods: Vec<_> = facts
        .iter()
        .filter(|row| {
            matches!(row.first(),
                Some(rows::Cell::Text(kind)) if kind == "reply_method"
            )
        })
        .collect();
    if enabled {
        assert!(
            matches!(reply_methods.as_slice(), [row] if matches!(row.as_slice(),
            [rows::Cell::Text(_), rows::Cell::Text(id), rows::Cell::Text(value)]
            if id == "reply" && value == "\"text\""))
        );
    } else {
        assert!(reply_methods.is_empty());
    }

    let mut receiver = store();
    let target = receiver.transaction().unwrap();
    apply(&target, &bytes).unwrap();
    write_session(
        &target,
        &reference,
        &json!({"harness":"claude-code","session":NATIVE,
        "lineage":"destination-line", "reply_method":"say"}),
    );
    assert!(take_pending(&target, &reference).unwrap());
    let tx = Tx::detached(&target, &reference);
    assert_eq!(
        tx.imported_display::<ReplyMethod>("reply_method", "reply")
            .unwrap(),
        enabled.then_some(ReplyMethod::Text)
    );
    assert_eq!(
        tx.imported_display::<ReplyMethod>("reply_method", "user")
            .unwrap(),
        None
    );

    let mut invalid = snapshot;
    invalid
        .tables
        .get_mut("harness_runner_imported_display")
        .unwrap()
        .rows
        .push(vec![
            rows::Cell::Text("reply_method".into()),
            rows::Cell::Text("malformed".into()),
            rows::Cell::Text("{}".into()),
        ]);
    assert!(display::validate(&invalid).is_err());
}

#[test]
fn turn_end_stamp_snapshot_preserves_null_and_legacy_bytes() {
    let mut source = store();
    let source = source.transaction().unwrap();
    let reference = seed(&source, crate::runner::host::CLAUDE_CODE);
    let legacy = snapshot(&source, &reference).unwrap();
    let put = |mid, word: Value| {
        source
            .execute(
                "INSERT INTO harness_runner_imported_display VALUES (?1,'turn_end_word',?2,?3)",
                params![reference, mid, word.to_string()],
            )
            .unwrap();
    };
    put("null-word", Value::Null);
    put("invalid-word", json!(" "));
    source.execute(
        "UPDATE harness_runner_moved_message SET beside=json_set(beside,'$.turn_end_word','sent') WHERE session_ref=?1 AND mid='reply'",
        [&reference],
    ).unwrap();
    assert_eq!(snapshot(&source, &reference).unwrap(), legacy);
    let bytes = snapshot_with_parts(&source, &reference, None, None, true).unwrap();

    let mut receiver = store();
    let target = receiver.transaction().unwrap();
    apply(&target, &bytes).unwrap();
    write_session(
        &target,
        &reference,
        &json!({"harness":"claude-code","session":NATIVE,"lineage":"destination-line"}),
    );
    assert!(take_pending(&target, &reference).unwrap());
    let tx = Tx::detached(&target, &reference);
    assert_eq!(
        tx.imported_display::<Value>("turn_end_word", "reply")
            .unwrap(),
        Some(json!("sent"))
    );
    assert_eq!(
        tx.imported_display::<Value>("turn_end_word", "null-word")
            .unwrap(),
        Some(Value::Null)
    );
    assert_eq!(
        tx.imported_display::<Value>("turn_end_word", "invalid-word")
            .unwrap(),
        None
    );
    assert_eq!(
        tx.imported_display::<Value>("turn_end_word", "user")
            .unwrap(),
        None
    );
}

/// A build from before sealed parts takes the snapshot versions 1 to 3 and refuses any other. It
/// would take in a chat with sealed messages without them, so the version has to stop it.
/// A chat takes its rule for section signs along only when a reply needs it: a receiver from before
/// the rule refuses a chat that has the number.
#[test]
fn a_chats_rule_for_section_signs_travels_with_a_reply_that_has_one() {
    let mut conn = store();
    let tx = conn.transaction().unwrap();
    let reference = seed(&tx, "pi");
    let travels = |own_signs: bool| {
        tx.execute(
            "UPDATE harness_runner_session
             SET record=json_set(json_remove(record,'$.own_signs'),'$.signs_after',4)
             WHERE session_ref=?1",
            [&reference],
        )
        .unwrap();
        if own_signs {
            Tx::detached(&tx, &reference).note_own_signs().unwrap();
        }
        let bytes = snapshot(&tx, &reference).unwrap();
        let sent: Value = serde_json::from_slice(&bytes).unwrap();
        decode(&bytes).unwrap();
        sent["session"].clone()
    };
    let plain = travels(false);
    assert!(plain.get("signs_after").is_none() && plain.get("own_signs").is_none());
    let signed = travels(true);
    assert_eq!(signed["signs_after"], 4);
    assert_eq!(signed["own_signs"], true);
}

#[test]
fn an_older_build_refuses_a_chat_whose_older_messages_are_sealed() {
    use crate::runner::store::closed_parts::carried::OwnPart;
    use thalamus_harness_archive::HARNESSES;

    const OLDER_BUILD_TAKES: std::ops::RangeInclusive<u64> = 1..=3;
    let earlier = json!([{
        "store": HARNESSES, "locator": "p1.00000000000000aa.identity",
        "incarnation": "incarnation", "position": "position", "first": 1, "tag_before": 0,
        "through": {"ordinal": 1, "mid": "before-cut", "tag_checkpoint": 80},
    }]);
    let sealed = SealedHistory {
        first: 2,
        undo_floor: 1,
        earlier: serde_json::from_value(earlier).unwrap(),
        given: Vec::new(),
        own: OwnPart {
            part: "part_own".into(),
            first: 2,
            tag_before: 80,
            reference: None,
        },
    };
    let mut source = store();
    let source = source.transaction().unwrap();
    let reference = seed(&source, crate::runner::host::PI);
    let version = |history: Option<SealedHistory>| {
        let bytes = snapshot_with_parts(&source, &reference, None, history, false).unwrap();
        let written: Value = serde_json::from_slice(&bytes).unwrap();
        written["version"].as_u64().unwrap()
    };
    assert!(OLDER_BUILD_TAKES.contains(&version(None)));
    assert!(!OLDER_BUILD_TAKES.contains(&version(Some(sealed))));
}

fn round_trip(harness: &str) {
    let mut source = store();
    let source = source.transaction().unwrap();
    let reference = seed(&source, harness);
    let content = b"resolved output reference bytes";
    let sha256 = output_refs(&source, &reference, content);
    let upload = b"the original media before host re-encoding";
    let upload_sha = format!("{:x}", Sha256::digest(upload));
    source.execute("INSERT INTO harness_runner_upload VALUES (?1,'source-upload-id','image/png',?2,?3,15,?2,NULL,0)", params![reference, upload.len() as i64, upload_sha]).unwrap();
    source
        .execute(
            "INSERT INTO harness_runner_upload_chunk VALUES (?1,'source-upload-id',0,?2)",
            params![reference, upload],
        )
        .unwrap();
    source.execute("INSERT INTO harness_runner_upload_digest VALUES (?1,?2,'source-upload-id','delivery-1')", params![reference,upload_sha]).unwrap();
    source
        .execute(
            "INSERT INTO harness_runner_output_ref_content VALUES (?1,'orphan',X'00')",
            [&reference],
        )
        .unwrap();
    let bytes = snapshot(&source, &reference).unwrap();
    assert_eq!(snapshot(&source, &reference).unwrap(), bytes);
    let text = std::str::from_utf8(&bytes).unwrap();
    for local in [
        "HOST_BODY_SECRET",
        "LEDGER_BODY_SECRET",
        "source-host",
        "source only",
        "source-journal",
        "local-provider",
        "old-plan",
        "CALL_SECRET",
        "RUN_EXECUTION_SECRET",
        "source-upload-id",
    ] {
        assert!(!text.contains(local), "snapshot includes {local}");
    }
    assert!(text.contains("runner-entry"));

    let mut receiver = store();
    let stage = receiver.transaction().unwrap();
    apply(&stage, &bytes).unwrap();
    assert!(session::read(&stage, &reference).unwrap().is_none());
    assert_eq!(
        apply(&stage, &bytes).unwrap_err().code(),
        "runner_import_already_pending"
    );
    stage.commit().unwrap();

    let admit = receiver.transaction().unwrap();
    write_session(
        &admit,
        &reference,
        &json!({"harness":harness,"session":NATIVE,"lineage":"receiver-line",
        "project_root":"/receiver","launch":{"bootstrap":"receiver-plan"},"host":{"id":"receiver-host"}}),
    );
    assert!(take_pending(&admit, &reference).unwrap());
    assert!(!take_pending(&admit, &reference).unwrap());
    assert_eq!(
        apply(&admit, &bytes).unwrap_err().code(),
        "session_already_exists"
    );
    admit.commit().unwrap();

    let receiver = receiver.transaction().unwrap();
    let record = session::read(&receiver, &reference).unwrap().unwrap();
    assert_eq!(record["history_version"], 3);
    assert_eq!(record["render_seq"], 9);
    assert_eq!(
        record["launch"],
        json!({"bootstrap":"receiver-plan","host_text_rules":1})
    );
    assert_eq!(record["project_root"], "/receiver");
    assert_eq!(record["host"]["id"], "receiver-host");
    assert_eq!(
        record["change"]["notes"][0]["texts"],
        json!(["delivered note"])
    );
    let tx = Tx::detached(&receiver, &reference);
    let facts = tx.message_send_facts("user").unwrap();
    assert!(facts.wrote_message && facts.marks.keep);
    assert_eq!(facts.sender.as_deref(), Some("agent-a"));
    let calls: Vec<display::CutCall> = tx.imported_display("cut_calls", "reply").unwrap().unwrap();
    assert_eq!(calls[0].cause, "incomplete");
    let stamp: RichUiStamp = tx.imported_display("rich_ui", "old-run").unwrap().unwrap();
    assert_eq!(
        serde_json::to_value(stamp).unwrap(),
        json!({"dialect":"1.0","catalog_digest":"c".repeat(64)})
    );
    assert_eq!(
        tx.imported_media("source-line", &upload_sha).unwrap(),
        Some(("image/png".into(), upload.len() as u64))
    );
    assert_eq!(
        tx.imported_media_range(&upload_sha, 4, 8).unwrap(),
        upload[4..12]
    );
    assert_eq!(
        tx.output_ref_content_range(&sha256, 0, content.len() as u64)
            .unwrap()
            .as_deref(),
        Some(content.as_slice())
    );
    let indexed: String = receiver.query_row("SELECT set_id FROM harness_runner_output_ref_id WHERE session_ref=?1 AND ref_id='ref-resolved'", [&reference], |row| row.get(0)).unwrap();
    assert_eq!(indexed, "set-id");
    assert!(tx
        .output_ref_content_range("orphan", 0, 1)
        .unwrap()
        .is_none());
    let document = decode(&bytes).unwrap();
    for required in [
        "harness_runner_message_index",
        "runner_part_number",
        "harness_runner_window_tag",
        "runner_compaction_session",
        "runner_compaction_progress",
        "harness_runner_signed_floor",
        "harness_runner_imported_display",
        "harness_runner_moved_message",
    ] {
        assert!(document.tables.contains_key(required), "missing {required}");
    }
    for (table, data) in document.tables {
        assert_eq!(
            serde_json::to_value(rows::read(&receiver, &reference, &table).unwrap()).unwrap(),
            serde_json::to_value(data).unwrap(),
            "changed {table}"
        );
    }
    assert_eq!(snapshot(&receiver, &reference).unwrap(), bytes);
    for (table, key) in [
        ("harness_delivery", NATIVE),
        ("harness_runner_send", reference.as_str()),
        ("harness_runner_content_source", reference.as_str()),
        ("harness_runner_payer_awaiting", reference.as_str()),
    ] {
        assert_eq!(
            move_sessions::rows_naming(&receiver, table, &reference, key).unwrap(),
            0,
            "{table}"
        );
    }
}

#[test]
fn opencode2_runner_snapshot_round_trip() {
    round_trip("opencode2");
}

#[test]
fn pi_runner_snapshot_round_trip() {
    round_trip("pi");
}

#[test]
fn pi_seal_boundary_moves_as_given_including_legacy_absence() {
    for boundary in [None, Some(3)] {
        let mut source = store();
        let source = source.transaction().unwrap();
        let reference = seed(&source, "pi");
        if let Some(boundary) = boundary {
            source.execute("UPDATE harness_runner_session SET record=json_set(record,'$.pi_seal_boundary',?2) WHERE session_ref=?1", params![reference, boundary]).unwrap();
        }
        let bytes = snapshot(&source, &reference).unwrap();
        assert_eq!(
            decode(&bytes)
                .unwrap()
                .session
                .get("pi_seal_boundary")
                .and_then(Value::as_u64),
            boundary.map(|ordinal| ordinal as u64)
        );

        let mut receiver = store();
        let admit = receiver.transaction().unwrap();
        apply(&admit, &bytes).unwrap();
        write_session(
            &admit,
            &reference,
            &json!({"harness":"pi","session":NATIVE,"lineage":"receiver-line","pi_seal_boundary":0}),
        );
        assert!(take_pending(&admit, &reference).unwrap());
        let saved = session::read(&admit, &reference).unwrap().unwrap();
        assert_eq!(
            saved.get("pi_seal_boundary").and_then(Value::as_u64),
            boundary.map(|ordinal| ordinal as u64)
        );
    }
}

#[test]
fn claude_code_runner_snapshot_round_trip() {
    round_trip("claude-code");
}

#[test]
fn media_size_boundary_moves_as_given_including_legacy_absence() {
    for boundary in [None, Some(3i64)] {
        let mut source = store();
        let source = source.transaction().unwrap();
        let reference = seed(&source, "opencode2");
        if let Some(boundary) = boundary {
            source
                .execute(
                    "INSERT INTO harness_runner_media_boundary(session_ref,ordinal) VALUES (?1,?2)",
                    params![reference, boundary],
                )
                .unwrap();
        }
        let bytes = snapshot(&source, &reference).unwrap();
        let mut receiver = store();
        let admit = receiver.transaction().unwrap();
        apply(&admit, &bytes).unwrap();
        write_session(
            &admit,
            &reference,
            &json!({"harness":"opencode2", "session":NATIVE,
            "lineage":"receiver-line"}),
        );
        admit
            .execute(
                "INSERT INTO harness_runner_media_boundary(session_ref,ordinal) VALUES (?1,0)",
                [&reference],
            )
            .unwrap();
        assert!(take_pending(&admit, &reference).unwrap());
        let saved = session::read(&admit, &reference).unwrap().unwrap();
        assert_eq!(
            saved.get("media_size_boundary").and_then(Value::as_i64),
            boundary
        );
    }
}

/// A chat that came back from a backup has a new history line, and the rows of the one before are
/// deleted in several writes. A move or a backup between two of them takes the new line alone.
#[test]
fn leaves_out_a_line_that_is_being_deleted() {
    let mut source = store();
    let source = source.transaction().unwrap();
    let reference = seed(&source, "claude-code");
    let whole = snapshot(&source, &reference).unwrap();
    for sql in [
        "INSERT INTO harness_runner_lineage(session_ref,lineage,entry_count,host_count,last_mid) VALUES (?1,'left-line',2,2,'user')",
        "INSERT INTO harness_runner_window VALUES (?1,'left-line',2,0,NULL,1)",
        "INSERT INTO harness_runner_entry VALUES (?1,'left-line',2,'user',20,'user',NULL,'host','host-digest','entry-digest','old-run','turn',NULL,1,16,NULL)",
        "INSERT INTO harness_runner_entry_part VALUES (?1,'left-line','user',0,'p0',0,'part-digest')",
    ] {
        source.execute(sql, [&reference]).unwrap();
        assert!(snapshot(&source, &reference).unwrap() == whole, "{sql}");
    }
    for table in ["window", "entry_part", "entry", "lineage"] {
        let sql = format!("DELETE FROM harness_runner_{table} WHERE lineage='left-line'");
        assert_eq!(source.execute(&sql, []).unwrap(), 1);
        assert!(snapshot(&source, &reference).unwrap() == whole, "{sql}");
    }
}

#[test]
fn refuses_unknown_version_and_dangling_reference_without_staging() {
    let mut source = store();
    let source = source.transaction().unwrap();
    let reference = seed(&source, "pi");
    output_refs(&source, &reference, b"needed immutable content");
    let mut target = store();
    let target = target.transaction().unwrap();
    assert_eq!(
        apply(&target, br#"{"version":99}"#).unwrap_err().code(),
        "unknown_runner_state_version"
    );
    let bytes = snapshot(&source, &reference).unwrap();
    let mut broken = decode(&bytes).unwrap();
    broken.tables.remove("harness_runner_entry");
    let error = apply(&target, &serde_json::to_vec(&broken).unwrap()).unwrap_err();
    assert_eq!(error.code(), "dangling_runner_state_reference");
    assert!(error.to_string().contains("harness_runner_entry_part"));
    let mut broken = decode(&bytes).unwrap();
    broken.tables.remove("harness_runner_output_ref_content");
    assert_eq!(
        apply(&target, &serde_json::to_vec(&broken).unwrap())
            .unwrap_err()
            .code(),
        "dangling_runner_state_reference"
    );
    apply(&target, &bytes).unwrap();
    abort(&target, &reference).unwrap();
    abort(&target, &reference).unwrap();
    apply(&target, &bytes).unwrap();
}

#[test]
fn apply_refuses_mistyped_portable_session_fields_before_staging() {
    let mut source = store();
    let source = source.transaction().unwrap();
    let reference = seed(&source, "pi");
    let bytes = snapshot(&source, &reference).unwrap();
    let mut receiver = store();
    let receiver = receiver.transaction().unwrap();
    for (field, bad) in [
        ("/lineage_no", json!("5")),
        ("/last_activity", json!(null)),
        ("/launch/host_text_rules", json!(u64::from(u32::MAX) + 1)),
        ("/change/notes/0/generation", json!(-1)),
    ] {
        let mut document: Value = serde_json::from_slice(&bytes).unwrap();
        *document["session"].pointer_mut(field).unwrap() = bad;
        let error = apply(&receiver, &serde_json::to_vec(&document).unwrap()).unwrap_err();
        assert_eq!(error.code(), "invalid_runner_state");
        let name = field.trim_start_matches('/').replace('/', ".");
        let name = name.strip_suffix(".0.generation").unwrap_or(&name);
        assert!(
            error.to_string().contains(&format!("session.{name}")),
            "{error}"
        );
    }
    apply(&receiver, &bytes).unwrap();
}

#[test]
fn apply_refuses_invalid_json_backed_columns_before_staging() {
    let mut source = store();
    let source = source.transaction().unwrap();
    let reference = seed(&source, "pi");
    output_refs(&source, &reference, b"needed immutable content");
    let bytes = snapshot(&source, &reference).unwrap();
    let mut receiver = store();
    let receiver = receiver.transaction().unwrap();
    for (table, column, row, bad) in [
        ("harness_runner_entry_media", "parts", 0, "[{}]"),
        ("harness_runner_window_transport", "record", 0, "not JSON"),
        ("harness_runner_entry", "raw", 1, "not JSON"),
        (
            "runner_compaction_progress",
            "requests",
            0,
            r#"[{"at_ms":"25"}]"#,
        ),
        ("harness_runner_output_ref_set", "descriptor", 0, "{}"),
    ] {
        let mut document = decode(&bytes).unwrap();
        let data = document.tables.get_mut(table).unwrap();
        let column_index = data.column(column).unwrap();
        data.rows[row][column_index] = rows::Cell::Text(bad.into());
        let error = apply(&receiver, &serde_json::to_vec(&document).unwrap()).unwrap_err();
        assert_eq!(error.code(), "invalid_runner_state");
        assert!(
            error.to_string().contains(&format!("{table}.{column}")),
            "{error}"
        );
    }
    apply(&receiver, &bytes).unwrap();
}

#[test]
fn a_snapshot_does_not_carry_unread_legacy_rows() {
    let mut source = store();
    let source = source.transaction().unwrap();
    let reference = seed(&source, "pi");
    source
        .execute(
            "INSERT INTO harness_runner_model_digest VALUES (?1,'reply','digest')",
            [&reference],
        )
        .unwrap();
    let document = decode(&snapshot(&source, &reference).unwrap()).unwrap();
    let legacy: Vec<_> = ["harness_runner_entry_fact", "harness_runner_model_digest"]
        .into_iter()
        .filter(|table| document.tables.contains_key(*table))
        .collect();
    assert!(
        legacy.is_empty(),
        "snapshot carries unread legacy tables {legacy:?}"
    );
}

#[test]
fn refuses_an_active_run_and_an_unclassified_session_table() {
    let mut conn = store();
    let tx = conn.transaction().unwrap();
    let reference = seed(&tx, "pi");
    tx.execute(
        "INSERT INTO harness_runner_run VALUES (?1,'busy',1,'{}','{\"state\":\"active\"}')",
        [&reference],
    )
    .unwrap();
    assert_eq!(snapshot(&tx, &reference).unwrap_err().code(), "run_active");
    tx.execute("DELETE FROM harness_runner_run", []).unwrap();
    tx.execute_batch("CREATE TABLE future_runner_rows(session_ref TEXT PRIMARY KEY NOT NULL)")
        .unwrap();
    tx.execute("INSERT INTO future_runner_rows VALUES (?1)", [&reference])
        .unwrap();
    assert_eq!(
        snapshot(&tx, &reference).unwrap_err().code(),
        "unclassified_runner_table"
    );
}

#[test]
fn refuses_a_malformed_tool_result_ride_instead_of_losing_its_next_render() {
    let mut conn = store();
    let tx = conn.transaction().unwrap();
    let reference = seed(&tx, "pi");
    tx.execute("UPDATE harness_runner_send SET record=json_set(record,'$.lineage','source-line','$.ordered',json(?2)) WHERE session_ref=?1",
        params![reference,json!({"tool_result":{"mid":"reply","call_key":"call","rendered":"previously delivered ride"}}).to_string()]).unwrap();
    assert_eq!(
        snapshot(&tx, &reference).unwrap_err().code(),
        "invalid_runner_state"
    );
}

#[test]
fn runner_snapshot_accepts_the_user_command_policy_without_an_invocation() {
    let mut conn = store();
    let tx = conn.transaction().unwrap();
    let reference = seed(&tx, "pi");
    tx.execute(
        "INSERT INTO harness_runner_user_command VALUES (?1,'','','true',NULL)",
        [&reference],
    )
    .unwrap();
    snapshot(&tx, &reference).unwrap();
}

#[test]
fn runner_snapshot_refuses_a_pending_user_command_invocation() {
    let mut conn = store();
    let tx = conn.transaction().unwrap();
    let reference = seed(&tx, "pi");
    tx.execute(
        "INSERT INTO harness_runner_user_command VALUES (?1,'invoke:pending','call','{}',NULL)",
        [&reference],
    )
    .unwrap();
    assert_eq!(
        snapshot(&tx, &reference).unwrap_err().code(),
        "command_pending"
    );
    tx.execute(
        "UPDATE harness_runner_user_command SET terminal_ms=100 WHERE session_ref=?1",
        [&reference],
    )
    .unwrap();
    snapshot(&tx, &reference).unwrap();
}

#[tokio::test]
async fn runner_snapshot_size_at_80k_messages() {
    let mut conn = store();
    let tx = conn.transaction().unwrap();
    let reference = seed(&tx, "opencode2");
    let output_bytes = vec![b'x'; 512 * 1024];
    output_refs(&tx, &reference, &output_bytes);
    tx.execute_batch(
        "CREATE TEMP TABLE number(n INTEGER PRIMARY KEY);
         INSERT INTO number WITH RECURSIVE count(n) AS (
           VALUES(1) UNION ALL SELECT n+1 FROM count WHERE n<79997
         ) SELECT n FROM count;",
    )
    .unwrap();
    for sql in [
        "INSERT INTO harness_runner_message_index SELECT ?1,printf('msg_%026d',n),n+3,1700000000000+n FROM number",
        "INSERT INTO harness_runner_message_numbers SELECT ?1,n+3,printf('msg_%026d',n),2*n+82,2*n+83 FROM number",
        "INSERT INTO runner_part_number SELECT ?1,2*n+82,1700000000000+n,printf('msg_%026d',n),printf('prt_%026d',2*n) FROM number",
        "INSERT INTO runner_part_number SELECT ?1,2*n+83,1700000000000+n,printf('msg_%026d',n),printf('prt_%026d',2*n+1) FROM number",
        "INSERT INTO harness_runner_entry SELECT ?1,'source-line',n+3,printf('msg_%026d',n),1700000000000+n,
           CASE n%2 WHEN 0 THEN 'assistant' ELSE 'user' END,NULL,'host',printf('%064x',n),printf('%064x',n+1),NULL,NULL,NULL,1,4096,NULL FROM number",
        "INSERT INTO harness_runner_entry_part SELECT ?1,'source-line',printf('msg_%026d',n),0,printf('prt_%026d',2*n),0,printf('%064x',n) FROM number",
        "INSERT INTO harness_runner_entry_part SELECT ?1,'source-line',printf('msg_%026d',n),1,printf('prt_%026d',2*n+1),1,printf('%064x',n+1) FROM number",
        "INSERT INTO harness_runner_window_tag SELECT ?1,'source-line',printf('msg_%026d',n),printf('prt_%026d',2*n),2*n+82 FROM number",
        "INSERT INTO harness_runner_window_tag SELECT ?1,'source-line',printf('msg_%026d',n),printf('prt_%026d',2*n+1),2*n+83 FROM number",
        "INSERT INTO harness_runner_entry_fact(session_ref,lineage,ordinal,mid,parts,chars_through,facts)
           SELECT ?1,'source-line',n+3,printf('msg_%026d',n),'[0,1]',4096*n,'{}' FROM number",
        "INSERT INTO harness_runner_entry_media SELECT ?1,'source-line',n+3,printf('%064x',n+1),'[]','[]' FROM number",
        "UPDATE harness_runner_window SET row_count=79999 WHERE session_ref=?1",
        "UPDATE harness_runner_lineage SET entry_count=80001,host_count=79998,last_mid=printf('msg_%026d',79997) WHERE session_ref=?1",
    ] {
        tx.execute(sql, [&reference]).unwrap();
    }
    let count: i64 = tx
        .query_row(
            "SELECT count(*) FROM harness_runner_message_index",
            [],
            |row| row.get::<_, i64>(0),
        )
        .unwrap();
    assert_eq!(count, 80_000);
    let start = std::time::Instant::now();
    let bytes = snapshot(&tx, &reference).unwrap();
    assert!((bytes.len() as u64) <= crate::agent_streams::frame::MAX_PAYLOAD);
    println!("runner_state: {count} messages, {} JSON bytes in {} ms, including {} raw output-reference bytes before base64", bytes.len(), start.elapsed().as_millis(), output_bytes.len());
    drop(tx);
    drop(conn);
    crate::agent_streams::measure_runner_state_append(bytes).await;
}

/// A computer move keeps what the runner's cut left out of a surviving call's result, and
/// the stored result message and part it shows on, as they were.
#[test]
fn a_moved_session_keeps_its_tool_result_cut_and_binding() {
    let mut source = store();
    let source = source.transaction().unwrap();
    let reference = seed(&source, crate::runner::host::PI);
    let key = format!("{NATIVE}/reply/call_1");
    source
        .execute(
            "INSERT INTO harness_runner_tool_result(session_ref,call_key,lines_omitted,bytes_omitted,result_mid,result_part)
             VALUES (?1,?2,2,7,'user','0')",
            params![reference, key],
        )
        .unwrap();
    let bytes = snapshot(&source, &reference).unwrap();
    let mut receiver = store();
    let target = receiver.transaction().unwrap();
    apply(&target, &bytes).unwrap();
    write_session(
        &target,
        &reference,
        &json!({"harness":"pi","session":NATIVE,"lineage":"receiver-line"}),
    );
    assert!(take_pending(&target, &reference).unwrap());
    let moved: (String, i64, i64, String, String) = target
        .query_row(
            "SELECT call_key,lines_omitted,bytes_omitted,result_mid,result_part
             FROM harness_runner_tool_result WHERE session_ref=?1",
            [&reference],
            |row| {
                Ok((
                    row.get(0)?,
                    row.get(1)?,
                    row.get(2)?,
                    row.get(3)?,
                    row.get(4)?,
                ))
            },
        )
        .unwrap();
    assert_eq!(moved, (key, 2, 7, "user".into(), "0".into()));
}

/// A finished run's record doesn't come along, only the messages that name it. The fences of the
/// receiver's store let those in, and stand again afterwards for everybody else.
#[test]
fn messages_of_finished_runs_pass_the_fences_of_a_used_store() {
    const OWNER: &str = "INSERT INTO harness_runner_mid_owner VALUES (?1,?2,'finished-run','turn')";
    let mut source = store();
    let source = source.transaction().unwrap();
    let reference = seed(&source, crate::runner::host::CLAUDE_CODE);
    past_run_fences(&source, || source.execute(OWNER, [&*reference, "reply"])).unwrap();
    let bytes = snapshot(&source, &reference).unwrap();
    let record = json!({"harness":"claude-code","session":NATIVE,"lineage":"destination-line"});

    let mut receiver = store();
    let target = receiver.transaction().unwrap();
    apply(&target, &bytes).unwrap();
    write_session(&target, &reference, &record);
    assert!(take_pending(&target, &reference).unwrap());
    let owner = |tx: &Transaction<'_>| -> String {
        let of_reply = "SELECT run_id FROM harness_runner_mid_owner WHERE mid='reply'";
        tx.query_row(of_reply, [], |row| row.get(0)).unwrap()
    };
    assert_eq!(owner(&target), "finished-run");
    let late = |tx: &Transaction<'_>| tx.execute(OWNER, [&*reference, "late"]).unwrap_err();
    assert!(late(&target).to_string().contains("retired session writer"));

    // The same for a chat that comes back unchanged to a copy that lost the row.
    past_run_fences(&target, || {
        target.execute("DELETE FROM harness_runner_mid_owner", [])
    })
    .unwrap();
    reopen(&target, &bytes).unwrap();
    assert_eq!(owner(&target), "finished-run");
    assert!(late(&target).to_string().contains("retired session writer"));
}
