use super::{
    mapping::{Mapping, Source},
    *,
};
use crate::claude_code::{
    journal::{marker, Journal},
    HARNESS,
};
use crate::runner::{
    stand_in::{fixture, owner, Fixture},
    tests::send,
    Binding, SendRecord, SendState,
};
use std::collections::BTreeMap;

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
    let mut transcript = Transcript::new(&mut bytes, Uuid::nil(), "/synthetic", 42);
    let mut mapping = Mapping::default();
    for (i, row) in rows.iter().enumerate() {
        let source = Source {
            mid: format!("oc-{}", i + 1),
            ordinal: i as u64 + 1,
        };
        let suffixes = rides.remove(&source.mid).unwrap_or_default();
        for mapped in mapping.push(source, row, suffixes).unwrap() {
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
    let captured: Value = serde_json::from_str(include_str!("resume-tail.json")).unwrap();
    let tail: Vec<String> = serde_json::from_value(captured["tail"].clone()).unwrap();
    let blobs = captured["blobs"].as_array().unwrap();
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
fn harness_move_management_admits_only_the_operator_and_prefrontal_abort() {
    use subc_protocol::Principal;
    let prefrontal = Principal::Reserved {
        module_id: "prefrontal".into(),
    };
    let unrelated = Principal::Reserved {
        module_id: "some-module".into(),
    };
    for method in [TRANSLATE, ABORT] {
        assert!(admit(method, Some(&Principal::Direct), false).is_ok());
        assert_eq!(
            admit(method, Some(&Principal::Direct), true)
                .unwrap_err()
                .code,
            "caller_forbidden"
        );
        assert_eq!(
            admit(method, Some(&unrelated), false).unwrap_err().code,
            "caller_forbidden"
        );
        assert_eq!(
            admit(method, None, false).unwrap_err().code,
            "caller_forbidden"
        );
    }
    assert_eq!(
        admit(TRANSLATE, Some(&prefrontal), false).unwrap_err().code,
        "caller_forbidden"
    );
    assert!(admit(ABORT, Some(&prefrontal), true).is_ok());
    record_refusal(
        "caller_forbidden",
        &admit(TRANSLATE, Some(&prefrontal), false).unwrap_err(),
    );
    assert_eq!(
        operation(br#"{"method":"harness_move.abort","params":{}}"#),
        Some(ABORT)
    );
}

#[test]
fn harness_move_resumes_partial_publication_without_replacing_an_occupied_path() {
    let root = tempfile::tempdir().unwrap();
    let root = std::fs::canonicalize(root.path()).unwrap();
    let intent = Intent {
        id: Uuid::new_v4(),
        destination: "synthetic".into(),
        folder: "/synthetic".into(),
        project: None,
        agent: "synthetic-agent".into(),
        setup: Setup {
            preset: "head".into(),
            model: target_model(),
        },
    };
    let files = Files::new(&root, &intent);
    files.prepare().unwrap();
    files::write(&files.staged_file, &json!({"synthetic":"journal"})).unwrap();
    files::write(&files.staged_list, &json!({"synthetic":"move list"})).unwrap();
    let journal = files::digest(&files.staged_file).unwrap();
    let list = files::digest(&files.staged_list).unwrap();
    let file = files.file.as_ref().unwrap();
    std::fs::write(file, b"unrelated").unwrap();
    assert!(files.publish(&journal, &list).is_err());
    assert_eq!(std::fs::read(file).unwrap(), b"unrelated");
    assert!(!files.list.exists());
    std::fs::remove_file(file).unwrap();
    // The failed process linked the journal, but had not linked the move list.
    std::fs::hard_link(&files.staged_file, file).unwrap();
    files.publish(&journal, &list).unwrap();
    assert_eq!(files::digest(&files.list).unwrap(), list);
    files.discard(Some((&journal, &list))).unwrap();
    assert!(!file.exists() && !files.list.exists());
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
    let f = fixture();
    let binding = owner();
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
    record.compaction =
        Some(serde_json::from_value(json!({"provider":"magic-context","preset":"head"})).unwrap());
    f.runner
        .store
        .write(&reference, |tx| tx.put_session(&record, f.runner.now()))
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
            to: HARNESS.into(),
            model: target_model(),
            through_mid: newest,
            dry_run: false,
        },
    )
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
    let (f, _, request) = source(false).await;
    let mut source = f.runner.session(&request.session_ref).unwrap().unwrap();
    source.launch.model = Some(target_model().open());
    let mut bytes = Vec::new();
    let mut transcript = reverse::Transcript::new(
        &mut bytes,
        &request.session_ref,
        Uuid::nil(),
        &source,
        &request.model,
        42,
    )
    .unwrap();
    for (i, body) in rows.iter().enumerate() {
        transcript
            .push(
                Source {
                    mid: format!("cc-{i}"),
                    ordinal: i as u64 + 1,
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

#[tokio::test]
async fn harness_move_reverse_parked_journal_reads_at_most_one_index_page() {
    let rows = (0..3 * SOURCE_PAGE)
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
    let journal = ParkedJournal::open(&session).unwrap();
    let error = journal.rows(mids.clone()).await.unwrap_err();
    assert!(error.message.contains("exceeds one source index page"));

    for (page, mids) in mids.chunks(SOURCE_PAGE).enumerate() {
        let rows = journal.rows(mids.to_vec()).await.unwrap();
        assert_eq!(rows.len(), SOURCE_PAGE);
        assert_eq!(
            rows[&mids[0]]["message"]["content"][0]["text"],
            format!("answer {}", page * SOURCE_PAGE)
        );
    }
}

#[tokio::test]
async fn harness_move_reverse_seeds_part_numbers_without_claiming_intake() {
    let (f, _, request) = source(false).await;
    let session = f.runner.session(&request.session_ref).unwrap().unwrap();
    let setup = Setup::source(&session, &request.model).unwrap();
    let intent = Intent::new(&session, Direction::ToOpenCode, setup);
    let newest = "msg_still_in_the_host";
    let ready = Ready {
        journal: String::new(),
        list: String::new(),
        cut: "msg_cut".into(),
        tail: transcript::Position {
            mid: newest.into(),
            ordinal: 7,
            digest: None,
        },
        numbers: Some((19, 19)),
        tag_floor: 19,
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
    let expected = format!("{}.1", rows[1]["id"].as_str().unwrap());
    assert_eq!(list["newest"]["mid"], expected);
    let tail = crate::neutral::opencode2::entry(0, &rows[3], 3, &Default::default())
        .unwrap()
        .unwrap();
    let mut mapped = [tail];
    crate::neutral::number(41, &mut mapped);
    assert_eq!(list["newest"]["digest"], json!(mapped[0].digest));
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
        .move_target(Direction::ToClaude, Uuid::nil(), &source, &setup)
        .await
        .unwrap();
    let wire = json!(MoveIn::new(&f.runner, &source, target, setup, mapped.list).await);
    let forward: Value = serde_json::from_str(include_str!("forward.json")).unwrap();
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
    let (f, _, request) = source(false).await;
    let (_, intent, _, _) = f
        .runner
        .freeze_translation(Direction::ToClaude, &request)
        .unwrap_or_else(|refusal| panic!("{refusal:?}"));
    let abort = cortexkit_role_agent_data::request::Request::decode(
        "agent_data.abort",
        &json!({
            "cutId": intent.cut_id(),
            "refs": [Ref::new("opencode2-session", request.session_ref.as_str())],
        }),
    )
    .unwrap();
    let refusal = f.runner.store.cuts.next(&abort).unwrap_err();
    assert_eq!(
        refusal.code,
        cortexkit_role_agent_data::errors::RefusalCode::IdReused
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
}

#[tokio::test]
async fn harness_move_refuses_a_same_harness_move() {
    let (f, _, mut request) = source(false).await;
    request.to = "opencode2".into();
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
