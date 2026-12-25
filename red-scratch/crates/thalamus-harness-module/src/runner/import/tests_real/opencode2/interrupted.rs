use super::*;

const TEST: &str = "runner::import::tests_real::opencode2::interrupted::real_opencode2_imports_interrupted_assistants_without_losing_ordinals";
const SYNTHETIC: &str = "io.cortexkit.thalamus.import.synthetic_completion";
const NATIVE: &str = "ses_00000000000000000000000000000046";

fn assistant(mid: &str, content: Value, created: u64) -> Value {
    json!({
        "type":"assistant", "id":mid, "time":{"created":created}, "model":native_model(),
        "agent":"build", "content":content, "cost":0,
        "tokens":{"input":0,"output":0,"reasoning":0,"cache":{"read":0,"write":0}},
    })
}

type Stored = (String, String, i64, String);
type StoredPart = (String, i64, i64, String);

fn stored(path: &Path) -> (Vec<Stored>, Vec<StoredPart>) {
    crate::host_db::open_readonly(path)
        .unwrap()
        .read(|conn| {
            let mut query = conn.prepare(
                "SELECT id,type,seq,data FROM session_message WHERE session_id=?1 ORDER BY seq",
            )?;
            let rows = query
                .query_map([NATIVE], |row| {
                    Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?))
                })?
                .collect::<rusqlite::Result<_>>()?;
            let mut query = conn.prepare(
                "SELECT message_id,time_created,time_updated,data FROM session_part
                 WHERE session_id=?1 ORDER BY message_id, ordinal",
            )?;
            let parts = query
                .query_map([NATIVE], |row| {
                    Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?))
                })?
                .collect::<rusqlite::Result<_>>()?;
            Ok((rows, parts))
        })
        .unwrap()
}

// Store interrupted rows directly: OpenCode's POST does not accept them as source data.
fn write_rows(database: &Path, rows: &[Value]) {
    let mut conn = rusqlite::Connection::open(database).unwrap();
    let tx = conn.transaction().unwrap();
    let last: i64 = tx
        .query_row(
            "SELECT MAX(seq) FROM session_message WHERE session_id=?1",
            [NATIVE],
            |row| row.get(0),
        )
        .unwrap();
    for (index, row) in rows.iter().enumerate() {
        let mut data = row.as_object().unwrap().clone();
        let mid = data.remove("id").unwrap();
        let kind = data.remove("type").unwrap();
        tx.execute(
            "INSERT INTO session_message(id,session_id,type,seq,time_created,time_updated,data)
             VALUES (?1,?2,?3,?4,?5,?5,?6)",
            rusqlite::params![
                mid.as_str(),
                NATIVE,
                kind.as_str(),
                last + index as i64 + 1,
                row["time"]["created"].as_i64().unwrap(),
                Value::Object(data).to_string()
            ],
        )
        .unwrap();
    }
    tx.commit().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.5.1, 2.6.6 or 2.6.7 in THALAMUS_OPENCODE2_BIN and the holder image"]
async fn real_opencode2_imports_interrupted_assistants_without_losing_ordinals() {
    let Some(source) = isolated(TEST, "XDG_DATA_HOME") else {
        return;
    };
    let binary = fs::canonicalize(std::env::var_os("THALAMUS_OPENCODE2_BIN").unwrap()).unwrap();
    let rig = Rig::new(binary.clone());
    let folder = rig.root.path().join("project");
    fs::create_dir(&folder).unwrap();
    let mids: Vec<_> = (0..12)
        .map(|row| format!("msg_{:012x}INTERRUPTED{row:04}", (CREATED_MS + row) * 4096))
        .collect();
    let at = |i| CREATED_MS + i;
    let user = |i: usize, text: &str| json!({"id":mids[i],"type":"user","text":text,"time":{"created":at(i as u64)}});
    let mut initial = fixture(&mids);
    initial.truncate(3);
    let source_server =
        SourceServer::start(&binary, &source, &folder, true, &rig.config.providers).await;
    source_server.seed(&folder, NATIVE, initial.clone());
    drop(source_server);

    let empty = assistant(&mids[3], json!([]), at(3));
    let mut text = assistant(
        &mids[5],
        json!([
            {"type":"reasoning","text":"INLINE_THINKING","time":{"created":at(5),"completed":at(9)}},
            {"type":"text","text":"PARTIAL_TEXT"}
        ]),
        at(5),
    );
    text["time"]["completed"] = Value::Null;
    text["error"] = json!({"type":"aborted","message":"Source interruption"});
    let mut tools = assistant(
        &mids[7],
        json!([
            {"type":"tool","id":"imported_call","name":"read","executed":false,
             "state":{"status":"completed","input":{"path":"synthetic.txt"},
                      "content":[{"type":"text","text":"SAVED_RESULT"}],"metadata":{}},
             "time":{"created":at(7),"ran":at(8),"completed":at(11)}}
        ]),
        at(7),
    );
    tools["finish"] = json!("tool-calls");
    let mut control = assistant(
        &mids[11],
        json!([{"type":"text","text":"COMPLETE_AFTER"}]),
        at(11),
    );
    control["finish"] = json!("stop");
    control["time"]["completed"] = json!(at(12));
    let split = assistant(&mids[9], json!([]), at(9));
    let split_text = json!({"type":"text","text":"SPLIT_TEXT"});
    let appended = [
        empty,
        user(4, "QUESTION_TEXT"),
        text,
        user(6, "QUESTION_TOOL"),
        tools,
        user(8, "QUESTION_SPLIT"),
        split,
        user(10, "QUESTION_AFTER"),
        control,
    ];
    let database = source.join("opencode/opencode.db");
    write_rows(&database, &appended);
    rusqlite::Connection::open(&database).unwrap().execute(
        "INSERT INTO session_part(session_id,message_id,ordinal,type,time_created,time_updated,data)
         VALUES (?1,?2,0,'text',?3,?4,?5)",
        rusqlite::params![NATIVE, mids[9], at(10) as i64, at(13) as i64, split_text.to_string()],
    ).unwrap();
    let before = stored(&database);
    assert_eq!(before.0.len(), mids.len());
    assert_eq!(before.1.len(), 1);
    let rows = [
        Row {
            mid: &mids[1],
            numbered: &[(0, "ORIGINAL_QUESTION")],
        },
        Row {
            mid: &mids[2],
            numbered: &[(1, "ORIGINAL_ANSWER")],
        },
        Row {
            mid: &mids[3],
            numbered: &[],
        },
        Row {
            mid: &mids[4],
            numbered: &[(0, "QUESTION_TEXT")],
        },
        Row {
            mid: &mids[5],
            numbered: &[(1, "PARTIAL_TEXT")],
        },
        Row {
            mid: &mids[6],
            numbered: &[(0, "QUESTION_TOOL")],
        },
        Row {
            mid: &mids[7],
            numbered: &[(0, "SAVED_RESULT")],
        },
        Row {
            mid: &mids[8],
            numbered: &[(0, "QUESTION_SPLIT")],
        },
        Row {
            mid: &mids[9],
            numbered: &[(0, "SPLIT_TEXT")],
        },
        Row {
            mid: &mids[10],
            numbered: &[(0, "QUESTION_AFTER")],
        },
        Row {
            mid: &mids[11],
            numbered: &[(0, "COMPLETE_AFTER")],
        },
    ];
    let (runner, running) = rig.open().await;
    let chat = Chat::install(&runner, &folder, "opencode2", NATIVE, &rows, rows.len()).await;
    assert_eq!(stored(&database), before, "import changed the source rows");

    let client = running.host().running_client().await.unwrap();
    let mut expected = initial;
    expected.extend(appended);
    expected[9]["content"] = json!([split_text]);
    for (index, completed) in [(3, at(3)), (5, at(9)), (7, at(11)), (9, at(13))] {
        let row = &mut expected[index];
        row["time"]["completed"] = json!(completed);
        row["metadata"] = json!({ (SYNTHETIC): true });
        if index != 5 {
            row["error"] =
                json!({"type":"aborted","message":"This reply was unfinished when imported."});
        }
    }
    let (landed, _) = client.messages(NATIVE, "asc", None, 50).await.unwrap();
    let ids = |rows: &[Value]| rows.iter().map(|row| row["id"].clone()).collect::<Vec<_>>();
    assert_eq!(
        ids(&landed),
        ids(&expected),
        "native import lost or reordered a message"
    );
    assert_eq!(landed, expected, "native list changed the stored payloads");
    for row in &expected {
        let mid = row["id"].as_str().unwrap();
        assert_eq!(
            client.message(NATIVE, mid).await.unwrap().as_ref(),
            Some(row),
            "native point read of {mid}"
        );
    }

    let cut = 9; // Cut through the split reply, leaving the complete reply after it.
    chat.start(&runner, &rig.mc, cut, None).await;
    let first = chat
        .turn(&runner, &rig.model, "FIRST_AFTER_INTERRUPTION_IMPORT")
        .await;
    chat.assert_first_request(&first, cut, None, "FIRST_AFTER_INTERRUPTION_IMPORT");
    assert!(!first.contains(SYNTHETIC));
    assert!(!first.contains("imported_call"));
    chat.assert_indexed(&runner, cut - 1, rows.len());
    chat.fill_prefix(&runner, cut).await;

    let (after, _) = client.messages(NATIVE, "asc", None, 50).await.unwrap();
    let new: Vec<_> = after[expected.len()..]
        .iter()
        .filter(|row| matches!(row["type"].as_str(), Some("user" | "assistant")))
        .collect();
    assert_eq!(new.len(), 2, "first post-import turn: {after:?}");
    let record = runner.session(&chat.reference).unwrap().unwrap();
    runner
        .store
        .read(&chat.reference, |tx| {
            for (index, mid) in mids
                .iter()
                .skip(1)
                .map(String::as_str)
                .chain(new.iter().map(|row| row["id"].as_str().unwrap()))
                .enumerate()
            {
                assert_eq!(
                    tx.entry_ordinal(&record.lineage, mid)?,
                    Some(index as u64 + 1),
                    "{mid}"
                );
            }
            Ok(())
        })
        .unwrap();
    running.shutdown().await;
}
