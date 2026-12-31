//! A harness move carries what the runner's cut left out of each tool result
//! (llm-runner §11.3.1) to the one destination result the move maps it to, in the shape
//! the destination's own display reads: Claude Code by call key, message and part,
//! OpenCode 2 by call key alone. A result without recorded counts gets none, and a result
//! whose destination can't be named exactly refuses the move.
use super::*;
use crate::claude_code::journal::Journal;
use crate::runner::harness_move::result_cuts::{Bound, SourceCuts};
use crate::runner::store::entries::{EntryInput, SourceCheckpoint};
use crate::runner::store::harness_content::ContentLocator;
use crate::runner::store::tool_call_records::{CallState, ToolCallRecord};
use cortexkit_role_llm_runner::tool_result_limit::ResultCut;

/// One carried count as the spool and the destination keep it:
/// `(call key, message, part, lines omitted, bytes omitted)`.
type Row = (String, Option<String>, Option<String>, u64, u64);

fn counted_tool(id: &str, status: &str) -> Value {
    let mut part = tool();
    part["id"] = json!(id);
    part["state"]["status"] = json!(status);
    if status == "error" {
        part["state"]["error"] = json!({"type":"tool.error","message":"synthetic failure"});
    }
    part
}

fn bound(call: &str, lines: usize, bytes: usize) -> Bound {
    Bound {
        call_key: format!("source/{call}"),
        cut: ResultCut::new(lines, bytes),
    }
}

/// [`map_with_rides`] through the counted entry point, with the counts each source row
/// (`oc-N`) holds.
fn map_counted(
    rows: &[Value],
    mut cuts: BTreeMap<String, SourceCuts>,
) -> Result<(Finished, Vec<u8>), String> {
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
        let counted = cuts.remove(&source.mid).unwrap_or_default();
        for mapped in
            mapping.push_counted(source, row, BTreeMap::new(), &counted, transcript.spool())?
        {
            transcript.push(mapped).map_err(|error| error.to_string())?;
        }
    }
    for mapped in mapping.finish() {
        transcript.push(mapped).map_err(|error| error.to_string())?;
    }
    let finished = transcript.finish(None).map_err(|error| error.to_string())?;
    Ok((finished, bytes))
}

/// The rows of the forward fixture: a counted answer whose results absorb two later
/// user rows, an uncut result beside the counted ones, an errored result with counts, a
/// later answer that reuses a call id with counts of its own in an added results entry,
/// and a standalone newest answer.
fn forward_rows() -> (Vec<Value>, BTreeMap<String, SourceCuts>) {
    let rows = vec![
        user("question"),
        assistant(
            "anthropic",
            json!([
                counted_tool("call_a", "completed"),
                counted_tool("call_b", "completed"),
                counted_tool("call_err", "error"),
            ]),
        ),
        user("mid-turn words"),
        user("more words"),
        assistant("anthropic", json!([counted_tool("call_a", "completed")])),
        assistant("anthropic", json!([{"type":"text","text":"newest"}])),
    ];
    let cuts = BTreeMap::from([
        (
            "oc-2".to_owned(),
            SourceCuts::from([
                ("0".into(), bound("call_a", 1, 2)),
                ("2".into(), bound("call_err", 3, 4)),
            ]),
        ),
        (
            "oc-5".to_owned(),
            SourceCuts::from([("0".into(), bound("call_a", 5, 6))]),
        ),
    ]);
    (rows, cuts)
}

/// The journal `bytes` as Claude Code's own index reads it: entry ids in order and each
/// entry's transcript row.
fn journal_entries(bytes: &[u8]) -> (Vec<String>, BTreeMap<String, Value>) {
    let mut file = tempfile::NamedTempFile::new().unwrap();
    file.write_all(bytes).unwrap();
    let mut journal = Journal::new(file.path());
    journal.refresh().unwrap();
    let mids: Vec<String> = journal
        .entries(true)
        .unwrap()
        .into_iter()
        .map(|entry| entry.mid)
        .collect();
    let ids: Vec<&str> = mids.iter().map(String::as_str).collect();
    let rows = journal
        .transcript_rows(true, &ids)
        .unwrap()
        .into_iter()
        .collect();
    (mids, rows)
}

#[test]
fn harness_move_forward_names_each_counted_result_where_claude_code_binds_it() {
    let (rows, cuts) = forward_rows();
    let (finished, bytes) = map_counted(&rows, cuts).unwrap();
    let carried = finished.list.messages.carried_cuts();
    let (mids, bodies) = journal_entries(&bytes);
    let codec = crate::runner::store::entry_codec::for_harness(HARNESS).unwrap();
    // Each count names the entry Claude Code's index gives the results, the display part
    // its codec gives the result block, and the call key `<answer entry>/<call id>` of
    // the answer entry right before it.
    let mut named = Vec::new();
    for (key, mid, part, lines, bytes) in &carried {
        let (mid, part) = (mid.as_deref().unwrap(), part.as_deref().unwrap());
        let at = mids.iter().position(|known| known == mid).unwrap();
        let message = &bodies[mid]["message"];
        assert_eq!(message["role"], "user");
        let call = codec
            .result_parts(message)
            .into_iter()
            .find(|shown| shown.part == part)
            .unwrap()
            .tool_call_id
            .to_owned();
        assert_eq!(bodies[&mids[at - 1]]["message"]["role"], "assistant");
        assert_eq!(*key, format!("{}/{call}", mids[at - 1]));
        named.push((at, call, part.to_owned(), *lines, *bytes));
    }
    named.sort();
    assert_eq!(
        named,
        vec![
            (2, "call_a".into(), "0".into(), 1, 2),
            (2, "call_err".into(), "2".into(), 3, 4),
            (4, "call_a".into(), "0".into(), 5, 6),
        ],
        "{carried:?}"
    );
    // The first results entry absorbed both later user rows after its results.
    let content = bodies[&mids[2]]["message"]["content"].as_array().unwrap();
    assert_eq!(content[1]["tool_use_id"], "call_b");
    assert!(content[3..]
        .iter()
        .any(|block| block["text"] == "mid-turn words"));
    let list = json!(finished.list);
    let added = list["messages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["mid"] == mids[4])
        .unwrap();
    assert_eq!(added["added"], true, "{list}");

    // A source without counts carries none.
    let (rows, _) = forward_rows();
    let (finished, _) = map_counted(&rows, BTreeMap::new()).unwrap();
    assert!(finished.list.messages.carried_cuts().is_empty());
}

#[tokio::test]
async fn harness_move_names_the_count_on_the_second_call_with_one_id() {
    let rows = vec![
        user("question"),
        assistant(
            "anthropic",
            json!([
                counted_tool("call_dup", "completed"),
                counted_tool("call_dup", "completed"),
            ]),
        ),
        assistant("anthropic", json!([{"type":"text","text":"newest"}])),
    ];
    let cuts = BTreeMap::from([(
        "oc-2".to_owned(),
        SourceCuts::from([("1".into(), bound("call_dup", 1, 2))]),
    )]);
    let (finished, bytes) = map_counted(&rows, cuts.clone()).unwrap();
    let (mids, bodies) = journal_entries(&bytes);
    let calls = &bodies[&mids[1]]["message"]["content"];
    let second = calls[1]["id"].as_str().unwrap();
    assert_eq!(calls[0]["id"], "call_dup");
    assert_ne!(second, "call_dup");
    let results = &bodies[&mids[2]]["message"]["content"];
    assert_eq!(results[0]["tool_use_id"], "call_dup");
    assert_eq!(results[1]["tool_use_id"], second);
    assert_eq!(
        finished.list.messages.carried_cuts(),
        [(
            format!("{}/{second}", mids[1]),
            Some(mids[2].clone()),
            Some("1".into()),
            1,
            2
        )]
    );

    let mut pi_bytes = Vec::new();
    let mut pi = crate::runner::harness_move::pi::Transcript::new(
        &mut pi_bytes,
        crate::runner::harness_move::pi::Session {
            source_ref: "sample",
            native: Uuid::nil().to_string(),
            name: "sample".into(),
            folder: "/synthetic".into(),
            created: 1,
            provider: "anthropic",
        },
        MoveList::new(42, spool::Spool::memory()),
        true,
        hosts(),
    );
    for (at, row) in rows.iter().enumerate() {
        let mid = format!("oc-{}", at + 1);
        pi.push(
            Source {
                mid: mid.clone(),
                ordinal: Some(at as u64 + 1),
            },
            Some(row),
            BTreeMap::new(),
            &cuts.get(&mid).cloned().unwrap_or_default(),
        )
        .unwrap();
    }
    let written = pi.finish(None).unwrap();
    let carried = written.list.messages.carried_cuts();
    let [(key, None, None, 1, 2)] = carried.as_slice() else {
        panic!("{carried:?}")
    };
    let (reply, call) = key.split_once('/').unwrap();
    assert!(!reply.is_empty());
    assert_eq!(call, second);

    let (f, _, request) = source(false).await;
    let previous = f.runner.session(&request.session_ref).unwrap().unwrap();
    let mut oc_bytes = Vec::new();
    let mut oc = reverse::Transcript::new(
        &mut oc_bytes,
        &request.session_ref,
        Uuid::nil(),
        &previous,
        &request.model,
        MoveList::new(42, spool::Spool::memory()),
        hosts(),
    )
    .unwrap();
    for (at, mid) in mids.iter().enumerate() {
        let cut = if at == 2 {
            SourceCuts::from([(
                "1".into(),
                Bound {
                    call_key: format!("{}/{second}", mids[1]),
                    cut: ResultCut::new(1, 2),
                },
            )])
        } else {
            SourceCuts::new()
        };
        oc.push_counted(
            Source {
                mid: mid.clone(),
                ordinal: Some(at as u64 + 1),
            },
            Some(&bodies[mid]),
            &cut,
        )
        .unwrap();
    }
    let written = oc.finish(None).unwrap();
    let imported: Value = serde_json::from_slice(&oc_bytes).unwrap();
    let reply = &imported["messages"][1];
    assert_eq!(reply["content"][0]["id"], "call_dup");
    assert_eq!(reply["content"][1]["id"], second);
    let mid = reply["id"].as_str().unwrap();
    assert_eq!(
        written.list.messages.carried_cuts(),
        [(format!("{mid}/{second}"), None, None, 1, 2)]
    );
}

fn tool_record(key: &str, call: &str) -> ToolCallRecord {
    ToolCallRecord {
        tool_route: None,
        call_key: key.into(),
        tool_call_id: call.into(),
        incarnation: "earlier".into(),
        provider: "aft".into(),
        tool: "echo".into(),
        schema_pin: "pin".into(),
        args_digest: "digest".into(),
        args: None,
        execution_mode: None,
        scope: "{}".into(),
        deadline_at: u64::MAX / 2,
        state: CallState::Dispatched,
        outcome: None,
        provider_key: key.into(),
        dispatches: 1,
        withdrawal: None,
        pre_tool: None,
    }
}

/// Record call `key` and settle it, with `cut` when the runner cut its answer.
fn settle(f: &Fixture, reference: &str, key: &str, call: &str, cut: Option<ResultCut>) {
    assert!(f
        .runner
        .record_tool_call(reference, &tool_record(key, call))
        .unwrap());
    let succeeded = json!({"outcome": "completed", "result": "ok"});
    let settled = match cut {
        Some(cut) => f
            .runner
            .settle_cut_tool_call_for_test(reference, key, "earlier", 1, &succeeded, cut),
        None => f
            .runner
            .settle_tool_call(reference, key, "earlier", 1, &succeeded),
    };
    assert!(settled.unwrap());
}

fn destination_rows(f: &Fixture, destination: &str) -> Vec<Row> {
    f.runner
        .store
        .snapshot(destination, |tx| {
            let mut query = tx.tx.prepare(
                "SELECT call_key,result_mid,result_part,lines_omitted,bytes_omitted
                 FROM harness_runner_tool_result WHERE session_ref=?1 ORDER BY call_key",
            )?;
            let rows = query.query_map([destination], |row| {
                Ok((
                    row.get(0)?,
                    row.get(1)?,
                    row.get(2)?,
                    row.get::<_, i64>(3)? as u64,
                    row.get::<_, i64>(4)? as u64,
                ))
            })?;
            rows.collect()
        })
        .unwrap()
}

/// An OpenCode 2 source's counts reach the Claude Code destination's results at
/// publication, under the source call's served key (an imported call's carrier key
/// first), and only for finished results the move carries: not for an uncut result, nor
/// for one the provider ran itself. A reused call id takes only its own answer's counts.
/// A changed staged spool publishes nothing; publishing again changes nothing; abort
/// erases what publication wrote.
#[tokio::test]
async fn harness_move_publishes_opencode_counts_to_claude_code_results_and_abort_erases_them() {
    let (f, _, mut request) = source(false).await;
    let reference = request.session_ref.clone();
    let mut session = f.runner.session(&reference).unwrap().unwrap();
    session.imported_calls = vec![crate::runner::call_identity::ImportedCalls {
        carrier: "earlier-runner".into(),
        through: None,
        keys: BTreeMap::from([("msg_tools/call_imp".into(), "carrier/imp".into())]),
    }];
    f.runner
        .store
        .write(&reference, |tx| tx.put_session(&session, f.runner.now()))
        .unwrap();
    settle(
        &f,
        &reference,
        "msg_tools/call_cut",
        "call_cut",
        Some(ResultCut::new(1, 2)),
    );
    settle(&f, &reference, "msg_tools/call_whole", "call_whole", None);
    settle(
        &f,
        &reference,
        "msg_tools/call_err",
        "call_err",
        Some(ResultCut::new(3, 4)),
    );
    settle(
        &f,
        &reference,
        "carrier/imp",
        "call_imp",
        Some(ResultCut::new(5, 6)),
    );
    settle(
        &f,
        &reference,
        "msg_tools/call_exec",
        "call_exec",
        Some(ResultCut::new(7, 7)),
    );
    settle(
        &f,
        &reference,
        "msg_later/call_cut",
        "call_cut",
        Some(ResultCut::new(8, 9)),
    );
    let n = f.clock.load(std::sync::atomic::Ordering::SeqCst);
    let mut executed = counted_tool("call_exec", "completed");
    executed["executed"] = json!(true);
    for (id, content, finish) in [
        (
            "msg_tools",
            json!([
                counted_tool("call_cut", "completed"),
                counted_tool("call_whole", "completed"),
                counted_tool("call_err", "error"),
                counted_tool("call_imp", "completed"),
                executed,
            ]),
            "tool-calls",
        ),
        (
            "msg_later",
            json!([counted_tool("call_cut", "completed")]),
            "tool-calls",
        ),
        ("msg_done", json!([{"type":"text","text":"done"}]), "stop"),
    ] {
        f.host.push(
            json!({"id": id, "type": "assistant", "time": {"created": n, "completed": n},
            "finish": finish, "content": content}),
        );
    }
    f.observe(&reference).await;
    request.through_mid = Some("msg_done".into());
    let root = f._dir.path();
    f.runner.set_harness_move_root(root.to_path_buf());
    let (head, intent, _, _) = record_sealed(&f.runner, Direction::ToClaude, &request).unwrap();
    let files = Files::new(root, &intent, hosts());
    let ready = f
        .runner
        .stage_translation(&files, &head, &reference, &intent)
        .await
        .unwrap();
    let destination = intent.destination.clone();

    // A staged spool that no longer matches its record publishes no counts.
    let spool_bytes = std::fs::read(&files.spool).unwrap();
    let mut changed = spool_bytes.clone();
    changed.push(0);
    std::fs::write(&files.spool, &changed).unwrap();
    assert!(f
        .runner
        .publish_translation(&head, &files, &intent, &ready)
        .await
        .is_err());
    assert!(destination_rows(&f, &destination).is_empty());
    std::fs::write(&files.spool, &spool_bytes).unwrap();

    f.runner
        .publish_translation(&head, &files, &intent, &ready)
        .await
        .unwrap();
    let list: Value = serde_json::from_slice(&std::fs::read(&files.staged_list).unwrap()).unwrap();
    let messages = list["messages"].as_array().unwrap();
    let at = |source: &str| {
        messages
            .iter()
            .position(|row| {
                row["source"]
                    .as_array()
                    .is_some_and(|origins| origins.iter().any(|entry| entry["mid"] == source))
                    && row["entry"]["role"] == "assistant"
            })
            .unwrap()
    };
    let moved = |source: &str| {
        messages[at(source)]["entry"]["mid"]
            .as_str()
            .unwrap()
            .to_owned()
    };
    // Each answer's results entry is the added entry right after it.
    let results_of = |source: &str| -> String {
        let next = &messages[at(source) + 1];
        assert_eq!(next["entry"]["role"], "user", "{list}");
        assert_eq!(next["entry"]["parts"], json!([]), "{list}");
        next["entry"]["mid"].as_str().unwrap().to_owned()
    };
    let (tools, later) = (moved("msg_tools"), moved("msg_later"));
    let (tools_results, later_results) = (results_of("msg_tools"), results_of("msg_later"));
    let row = |answer: &str, call: &str, results: &str, part: &str, lines, bytes| -> Row {
        (
            format!("{answer}/{call}"),
            Some(results.to_owned()),
            Some(part.to_owned()),
            lines,
            bytes,
        )
    };
    let mut expected = vec![
        row(&tools, "call_cut", &tools_results, "0", 1, 2),
        row(&tools, "call_err", &tools_results, "2", 3, 4),
        row(&tools, "call_imp", &tools_results, "3", 5, 6),
        row(&later, "call_cut", &later_results, "0", 8, 9),
    ];
    expected.sort();
    assert_eq!(destination_rows(&f, &destination), expected);

    // The destination's display reads them by message and part.
    let shown = f
        .runner
        .store
        .snapshot(&destination, |tx| {
            let mut query = tx.tx.prepare(
                "SELECT result_part FROM harness_runner_tool_result
                 INDEXED BY harness_runner_tool_result_by_part
                 WHERE session_ref=?1 AND result_mid=?2 AND lines_omitted IS NOT NULL
                 ORDER BY result_part",
            )?;
            let parts = query
                .query_map(rusqlite::params![destination, tools_results], |row| {
                    row.get(0)
                })?
                .collect::<rusqlite::Result<Vec<String>>>()?;
            Ok(parts)
        })
        .unwrap();
    assert_eq!(shown, ["0", "2", "3"]);

    // A retried publication writes the same rows again.
    let spool = spool::Spool::read(&files.spool).unwrap();
    for _ in 0..2 {
        spool
            .publish_result_cuts(&f.runner.store, &destination, || {})
            .unwrap();
        assert_eq!(destination_rows(&f, &destination), expected);
    }
    drop(spool);

    assert_eq!(
        f.runner
            .abort_translation(Abort {
                session_ref: reference.clone(),
            })
            .await
            .unwrap(),
        json!({"aborted": true})
    );
    assert!(destination_rows(&f, &destination).is_empty());
    eprintln!(
        "HARNESS_MOVE_CUT_COUNTS forward carried {} counted results",
        expected.len()
    );
}

/// A spool staged before moves carried counts holds no table for them; publishing it
/// still succeeds and writes none.
#[tokio::test]
async fn harness_move_publishes_a_spool_staged_before_counts_were_carried() {
    let (f, _, request) = source(false).await;
    let path = f._dir.path().join("old-spool.sqlite");
    rusqlite::Connection::open(&path)
        .unwrap()
        .execute_batch(
            "CREATE TABLE moves(seq INTEGER PRIMARY KEY, source_entry INTEGER, entry INTEGER, mid TEXT NOT NULL,
                source_mid TEXT, merged_into INTEGER, added INTEGER NOT NULL);
            CREATE TABLE facts(seq INTEGER PRIMARY KEY, kind TEXT NOT NULL, source TEXT NOT NULL, value TEXT NOT NULL, element INTEGER NOT NULL);",
        )
        .unwrap();
    let spool = spool::Spool::read(&path).unwrap();
    let destination = "synthetic-unadmitted-destination";
    spool
        .publish_display(&f.runner.store, destination, || {})
        .unwrap();
    spool
        .publish_result_cuts(&f.runner.store, destination, || {})
        .unwrap();
    assert!(destination_rows(&f, destination).is_empty());
    assert!(f.runner.session(&request.session_ref).unwrap().is_some());
}

/// A parked Claude Code source whose journal is the forward fixture's translation, with
/// its intake's bindings set to `bound`, and the journal's entry ids and rows.
async fn parked_claude_source(
    bound: &[Row],
) -> (Fixture, String, Vec<String>, BTreeMap<String, Value>) {
    let direction = Direction::ToOpenCode;
    let f = crate::runner::stand_in::fixture_for_harness_move(
        direction.source().unwrap(),
        direction.target(),
    );
    let (f, mut owner, request) = source_with_fixture(direction, false, f, true).await;
    let mut session = f.runner.session(&request.session_ref).unwrap().unwrap();
    let name = Uuid::nil().to_string();
    owner.identity = subc_protocol::BindIdentity::new(HARNESS, &name);
    let reference = owner.session_ref().unwrap();
    let file = f._dir.path().join("source-cut-counts.jsonl");
    let (rows, cuts) = forward_rows();
    let (_, journal) = map_counted(&rows, cuts).unwrap();
    std::fs::write(&file, &journal).unwrap();
    let (mids, bodies) = journal_entries(&journal);
    session.session.clone_from(&name);
    session.key.clone_from(&reference);
    session.host = None;
    session.parked = true;
    session.content = Some(ContentLocator::ClaudeCode {
        file,
        session: name,
    });
    f.runner
        .store
        .write(&reference, |tx| {
            tx.put_session(&session, f.runner.now())?;
            for mid in &mids {
                let role = bodies[mid]["message"]["role"].as_str().unwrap();
                tx.append_entries_as(
                    crate::compaction::ANTHROPIC_SERIALIZER_PROFILE,
                    &session.lineage,
                    &[EntryInput {
                        mid,
                        raw: &bodies[mid].to_string(),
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
            for (key, mid, part, lines, bytes) in bound {
                tx.tx.execute(
                    "INSERT INTO harness_runner_tool_result
                       (session_ref,call_key,lines_omitted,bytes_omitted,result_mid,result_part)
                     VALUES (?1,?2,?3,?4,?5,?6)",
                    rusqlite::params![reference, key, *lines as i64, *bytes as i64, mid, part],
                )?;
            }
            Ok(())
        })
        .unwrap();
    (f, reference, mids, bodies)
}

async fn map_parked(
    f: &Fixture,
    reference: &str,
) -> Result<(Finished, Value), crate::runner::Refusal> {
    let head = f
        .runner
        .store
        .snapshot(reference, |tx| Head::read(tx, Direction::ToOpenCode))
        .unwrap()
        .unwrap();
    let mut bytes = Vec::new();
    let transcript = reverse::Transcript::new(
        &mut bytes,
        reference,
        Uuid::nil(),
        &head.session,
        &target_model(),
        MoveList::new(0, spool::Spool::memory()),
        hosts(),
    )
    .unwrap();
    let finished = f
        .runner
        .test_map_to_opencode(reference, &head, transcript)
        .await?;
    Ok((finished, serde_json::from_slice(&bytes).unwrap()))
}

/// A Claude Code source's counts, read only by the stored message and part its intake
/// bound, reach the OpenCode 2 tool part the move completes with that result, under the
/// new message id and call id that OpenCode 2's display keys the call by. A result
/// without bound counts gets none; a later answer reusing a call id keeps its own.
/// Round trip: the source's bindings are exactly what the forward move writes.
#[tokio::test]
async fn harness_move_carries_claude_code_counts_to_the_opencode_tool_part_it_completes() {
    let (rows, cuts) = forward_rows();
    let (finished, _) = map_counted(&rows, cuts).unwrap();
    let bound = finished.list.messages.carried_cuts();
    assert_eq!(bound.len(), 3);
    let (f, reference, _, _) = parked_claude_source(&bound).await;
    let (moved, import) = map_parked(&f, &reference).await.unwrap();
    let list = json!(moved.list);
    let new_id = |source: &str| -> String {
        list["messages"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["source_mid"] == source)
            .and_then(|row| row["mid"].as_str())
            .unwrap()
            .to_owned()
    };
    let mut expected: Vec<Row> = bound
        .iter()
        .map(|(key, _, _, lines, bytes)| {
            let (answer, call) = key.rsplit_once('/').unwrap();
            (
                format!("{}/{call}", new_id(answer)),
                None,
                None,
                *lines,
                *bytes,
            )
        })
        .collect();
    expected.sort();
    let carried = moved.list.messages.carried_cuts();
    assert_eq!(carried, expected);
    // Each key names an OpenCode 2 assistant row and its one completed tool part.
    let import_rows = import["messages"].as_array().unwrap();
    for (key, ..) in &carried {
        let (id, call) = key.rsplit_once('/').unwrap();
        let row = import_rows.iter().find(|row| row["id"] == id).unwrap();
        let parts: Vec<_> = row["content"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|part| part["type"] == "tool" && part["id"] == call)
            .collect();
        assert_eq!(parts.len(), 1, "{row}");
        assert!(
            matches!(
                parts[0]["state"]["status"].as_str(),
                Some("completed" | "error")
            ),
            "{row}"
        );
    }
    // Published, OpenCode 2's display finds them by call key alone.
    let destination = "synthetic-opencode-destination";
    moved
        .list
        .messages
        .publish_result_cuts(&f.runner.store, destination, || {})
        .unwrap();
    assert_eq!(destination_rows(&f, destination), expected);
}

/// A count bound to a part that the source row doesn't hold as that call's result is a
/// known fact the move can't place: it refuses rather than drop or guess.
#[tokio::test]
async fn harness_move_reverse_refuses_counts_it_cannot_place() {
    let (rows, cuts) = forward_rows();
    let (finished, _) = map_counted(&rows, cuts).unwrap();
    let mut bound = finished.list.messages.carried_cuts();
    // The first slash separates the answer from the full model call ID.
    // A different ID with the same suffix is not the call in the journal.
    let mut suffix = bound.clone();
    suffix[0].0 = suffix[0].0.replacen('/', "/different/", 1);
    let (f, reference, _, _) = parked_claude_source(&suffix).await;
    let refusal = map_parked(&f, &reference)
        .await
        .err()
        .expect("accepted a suffix instead of the full call ID");
    assert!(refusal.message.contains("don't match"), "{refusal:?}");

    // Point the uncut neighbour's part at the bound call.
    bound[0].2 = Some("1".into());
    let (f, reference, _, _) = parked_claude_source(&bound).await;
    let refusal = map_parked(&f, &reference).await.err().unwrap();
    assert!(refusal.message.contains("don't match"), "{refusal:?}");

    // Without any bound counts the same source moves and carries none.
    let (f, reference, _, _) = parked_claude_source(&[]).await;
    let (moved, _) = map_parked(&f, &reference).await.unwrap();
    assert!(moved.list.messages.carried_cuts().is_empty());
}
