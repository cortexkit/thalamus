use super::*;
use crate::runner::store::entry_codec::EntryCodec;
use crate::sqlite_integer::sql_i64;
use crate::StoreAssembly;
use serde_json::json;

fn version(store: &Store, reference: &str) -> u64 {
    store
        .read(reference, |tx| tx.session::<Value>())
        .unwrap()
        .unwrap()["history_version"]
        .as_u64()
        .unwrap()
}

fn queued(store: &Store) -> Vec<String> {
    store
        .db
        .with_read(|c| {
            c.prepare("SELECT session_ref FROM harness_runner_media_backfill ORDER BY session_ref")?
                .query_map([], |r| r.get(0))?
                .collect()
        })
        .unwrap()
}

/// A store last served under display rules 3 puts exactly its live OpenCode 2 sessions on
/// the backfill's list at the next start, raising none of them yet: which of them hold
/// a tool-result image stored without a media record is known only once their messages
/// are read back. The next start finds the rules applied and queues nothing again, and
/// the pass is recorded finished once the list is empty, and only then.
#[test]
fn a_start_queues_each_live_opencode2_session_once_and_raises_none() {
    let dir = tempfile::tempdir().unwrap();
    let (db, _ledger) = crate::tests::open(&dir.path().join("store.db"));
    let store = Store::open(db).unwrap();
    let sessions = [
        ("oc2", crate::runner::host::OPENCODE2, false),
        ("oc2-gone", crate::runner::host::OPENCODE2, true),
        ("pi", "pi", false),
        ("oc1", "opencode", false),
    ];
    for (reference, harness, expired) in sessions {
        store
            .write(reference, |tx| {
                tx.put_session(
                    &json!({"lineage": format!("lin_{reference}"), "harness": harness,
                        "expired_at": if expired { json!(9) } else { Value::Null }}),
                    1,
                )
            })
            .unwrap();
    }
    store
        .db
        .with_conn(|c| {
            c.execute_batch(
                "UPDATE harness_runner_display_rules SET applied=3;
                 UPDATE harness_runner_media_backfill_totals SET finished=0;",
            )
        })
        .unwrap();
    let before: Vec<u64> = sessions.iter().map(|s| version(&store, s.0)).collect();
    assert_eq!(store.raise_history_for_display_rules(2).unwrap(), 0);
    assert_eq!(
        queued(&store),
        ["oc2"],
        "only a live OpenCode 2 session is checked"
    );
    let after: Vec<u64> = sessions.iter().map(|s| version(&store, s.0)).collect();
    assert_eq!(
        after, before,
        "the start raised a session it hasn't checked"
    );
    assert_eq!(store.settle_media_backfill().unwrap(), Settled::Pending);

    // A second start: the rules are applied, so nothing is queued again.
    store
        .write("oc2", |tx| {
            tx.tx.execute(
                "DELETE FROM harness_runner_media_backfill WHERE session_ref=?1",
                [tx.session_ref],
            )
        })
        .unwrap();
    assert_eq!(store.raise_history_for_display_rules(3).unwrap(), 0);
    assert!(
        queued(&store).is_empty(),
        "a second start queued the session again"
    );
    assert_eq!(
        store.settle_media_backfill().unwrap(),
        Settled::Finished(Fixed::default())
    );
    assert_eq!(store.settle_media_backfill().unwrap(), Settled::Done);
}

/// A store with no OpenCode 2 session records the pass finished at the start itself.
#[test]
fn a_store_without_opencode2_sessions_has_nothing_to_check() {
    let dir = tempfile::tempdir().unwrap();
    let (db, _ledger) = crate::tests::open(&dir.path().join("store.db"));
    let store = Store::open(db).unwrap();
    store
        .db
        .with_conn(|c| c.execute("UPDATE harness_runner_display_rules SET applied=3", []))
        .unwrap();
    store.raise_history_for_display_rules(2).unwrap();
    assert_eq!(store.settle_media_backfill().unwrap(), Settled::Done);
}

const PROFILE: &str = crate::compaction::OPENCODE2_SERIALIZER_PROFILE;

/// One message to store directly as an earlier build left it: the row as OpenCode 2
/// serves it, the part list its record keeps, and whether the runner holds its body
/// (otherwise the pass reads it back from the harness).
struct Stored {
    row: Value,
    parts: Value,
    held: bool,
}

/// The part list this build's codec gives `row`.
fn current_parts(row: &Value) -> Value {
    let (_, parts, _) = crate::runner::store::entry_codec::opencode2::OpenCode2
        .describe(row, false)
        .unwrap();
    serde_json::to_value(parts).unwrap()
}

/// Store `rows` as `session_ref`'s messages on line `lineage`, from ordinal 1, each with
/// a descriptor record keeping the given part list, in one transaction.
fn store_rows(store: &Store, session_ref: &str, lineage: &str, rows: &[Stored]) {
    store
        .db
        .with_conn(|c| {
            let tx = c.unchecked_transaction()?;
            tx.execute(
                "INSERT OR IGNORE INTO harness_runner_lineage(session_ref, lineage) VALUES (?1,?2)",
                params![session_ref, lineage],
            )?;
            let mut entry = tx.prepare(
                "INSERT INTO harness_runner_entry(session_ref, lineage, ordinal, mid, written_at, \
                 role, origin, host_semantic_digest, entry_digest, tag_rendered, raw_bytes, raw) \
                 VALUES (?1,?2,?3,?4,1,?5,'host','d',?6,0,?7,?8)",
            )?;
            let mut record = tx.prepare(
                "INSERT INTO harness_runner_entry_media(session_ref, lineage, ordinal, digest, parts, payloads) \
                 VALUES (?1,?2,?3,?4,?5,'[]')",
            )?;
            for (index, stored) in rows.iter().enumerate() {
                let ordinal = index as u64 + 1;
                let served = crate::runner::store::harness_content::served_message(PROFILE, crate::neutral::reply_text::Cleaning::AsWritten, &stored.row)
                    .unwrap();
                let raw = stored.row.to_string();
                entry.execute(params![
                    session_ref,
                    lineage,
                    sql_i64(ordinal)?,
                    stored.row["id"].as_str().unwrap(),
                    crate::runner::store::entry_codec::opencode2::model_role(&stored.row).unwrap(),
                    crate::runner::store::harness_content::entry_digest(&served),
                    sql_i64(raw.len())?,
                    stored.held.then_some(&raw),
                ])?;
                record.execute(params![
                    session_ref,
                    lineage,
                    sql_i64(ordinal)?,
                    cortexkit_role_llm_runner::content_digest::content_digest(&served),
                    stored.parts.to_string(),
                ])?;
            }
            drop((entry, record));
            tx.commit()
        })
        .unwrap();
}

fn put_live_session(store: &Store, reference: &str, harness: &str) {
    store
        .write(reference, |tx| {
            tx.put_session(
                &json!({"lineage": format!("lin_{reference}"), "harness": harness,
                    "expired_at": null}),
                1,
            )
        })
        .unwrap();
}

/// The bodies the harness stores for `rows`, by message id, as a read back returns them.
fn bodies(rows: &[Stored]) -> std::collections::HashMap<String, Value> {
    rows.iter()
        .map(|stored| {
            (
                stored.row["id"].as_str().unwrap().to_owned(),
                stored.row.clone(),
            )
        })
        .collect()
}

/// Run `session_ref`'s pass to its end one step at a time, as the runner's sweep does,
/// reading back from `bodies` what the runner doesn't hold. Returns how many steps ran.
fn run_pass(
    store: &Store,
    session_ref: &str,
    bodies: &std::collections::HashMap<String, Value>,
) -> usize {
    let codec =
        crate::runner::store::entry_codec::for_harness(crate::runner::host::OPENCODE2).unwrap();
    let mut steps = 0;
    while let Some(step) = store
        .snapshot(session_ref, |tx| tx.media_backfill_step())
        .unwrap()
    {
        steps += 1;
        assert!(steps < 100_000, "the pass never ended");
        match step {
            // No OpenCode 2 database stands behind these sessions.
            Step::Scan { .. } => store
                .write(session_ref, |tx| tx.media_backfill_scanned(&[], None, true))
                .unwrap(),
            Step::Read => {
                let batch = store
                    .snapshot(session_ref, |tx| tx.media_backfill_batch(32))
                    .unwrap();
                store
                    .write(session_ref, |tx| {
                        tx.stage_media_records(codec, &batch, bodies)
                    })
                    .map(drop)
                    .unwrap()
            }
            Step::Finish => store
                .write(session_ref, |tx| tx.finish_media_backfill(7))
                .map(drop)
                .unwrap(),
        }
    }
    steps
}

/// The part keys and digests `ordinal`'s record on `lineage` keeps.
fn record_parts(store: &Store, session_ref: &str, lineage: &str, ordinal: u64) -> Value {
    let parts: String = store
        .db
        .with_read(|c| {
            c.query_row(
                "SELECT parts FROM harness_runner_entry_media WHERE session_ref=?1 AND lineage=?2 AND ordinal=?3",
                params![session_ref, lineage, sql_i64(ordinal)?],
                |r| r.get(0),
            )
        })
        .unwrap();
    serde_json::from_str(&parts).unwrap()
}

fn candidates(store: &Store) -> Vec<(String, String)> {
    store
        .db
        .with_read(|c| {
            c.prepare(
                "SELECT session_ref, mid FROM harness_runner_media_backfill_candidate ORDER BY session_ref, mid",
            )?
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?
            .collect()
        })
        .unwrap()
}

/// The OpenCode 2 rows whose records earlier builds stored with too few part digests,
/// each beside the right record for a row of the same kind.
fn short_and_right_rows() -> Vec<Stored> {
    let file = json!({"mime": "text/plain", "name": "a.txt", "uri": "file:///a.txt"});
    let old_user = json!({"id": "msg_01", "type": "user", "time": {"created": 1},
        "text": "Read this.", "skills": [{"name": "review", "text": "Review it."}],
        "files": [file]});
    let synthetic = json!({"id": "msg_02", "type": "synthetic", "time": {"created": 2},
        "text": "A notice."});
    let system = json!({"id": "msg_03", "type": "system", "time": {"created": 3},
        "text": "<context key=\"k\">\nRules.\n</context>",
        "description": "Instructions updated: api/k", "metadata": {"notice": "instructions"}});
    let skill = json!({"id": "msg_04", "type": "skill", "time": {"created": 4},
        "skill": "fixture", "name": "fixture", "text": "Skill text."});
    let moved = json!({"id": "msg_05", "type": "location-switched", "time": {"created": 5},
        "location": {"directory": "/work/next"}});
    let shell = json!({"id": "msg_06", "type": "shell", "time": {"created": 6, "completed": 7},
        "shellID": "sh_1", "command": "echo hi", "status": "exited", "exit": 0,
        "output": {"output": "hi\n", "cursor": 3, "size": 3, "truncated": false}});
    let switched = json!({"id": "msg_07", "type": "model-switched", "time": {"created": 8},
        "model": {"id": "m", "providerID": "p"}});
    let new_user = json!({"id": "msg_08", "type": "user", "time": {"created": 9},
        "text": "Thanks."});
    let files_only = json!({"id": "msg_09", "type": "user", "time": {"created": 10},
        "text": "", "files": [file]});
    let reply = json!({"id": "msg_10", "type": "assistant", "time": {"created": 11, "completed": 12},
        "content": [{"type": "text", "text": "Done."}]});
    // The list an earlier build stored for a user row: its files alone.
    let files_part = json!([{"part": "file:0",
        "digest": cortexkit_role_llm_runner::content_digest::content_digest(&file)}]);
    vec![
        Stored {
            row: old_user,
            parts: files_part.clone(),
            held: false,
        },
        Stored {
            row: synthetic,
            parts: json!([]),
            held: true,
        },
        Stored {
            row: system,
            parts: json!([]),
            held: false,
        },
        Stored {
            row: skill,
            parts: json!([]),
            held: false,
        },
        Stored {
            row: moved,
            parts: json!([]),
            held: false,
        },
        Stored {
            row: shell,
            parts: json!([]),
            held: false,
        },
        Stored {
            row: switched.clone(),
            parts: current_parts(&switched),
            held: false,
        },
        Stored {
            parts: current_parts(&new_user),
            row: new_user,
            held: false,
        },
        Stored {
            row: files_only,
            parts: files_part,
            held: false,
        },
        Stored {
            parts: current_parts(&reply),
            row: reply,
            held: false,
        },
    ]
}

/// A store last served under display rules 4, whose tool-result image pass is done,
/// holds OpenCode 2 records an earlier build stored with too few part digests: a user
/// row's files alone, and nothing for a synthetic, system, skill, location-switched or
/// foreground shell row. The next start names only the user and system rows whose
/// records may be short, from the records alone, and raises no session. The pass reads
/// those back and replaces exactly the records whose count differs from the contract's
/// with the ones intake gives now, which a provider's check accepts; a model switch, an
/// empty prompt with files, a prompt and a reply described by this build keep theirs.
/// The session is raised exactly once, a session with nothing to replace not at all,
/// and a later start names nothing again.
#[test]
fn a_start_names_records_short_of_part_digests_and_the_pass_replaces_them_once() {
    let dir = tempfile::tempdir().unwrap();
    let (db, _ledger) = crate::tests::open(&dir.path().join("store.db"));
    let store = Store::open(db).unwrap();
    for reference in ["oc2", "plain"] {
        put_live_session(&store, reference, crate::runner::host::OPENCODE2);
    }
    put_live_session(&store, "pi", "pi");
    let rows = short_and_right_rows();
    store_rows(&store, "oc2", "lin_oc2", &rows);
    // A session whose every record is right; its model switch is still read back once.
    let plain: Vec<Stored> = rows[6..]
        .iter()
        .map(|stored| Stored {
            row: stored.row.clone(),
            parts: stored.parts.clone(),
            held: false,
        })
        .collect();
    store_rows(&store, "plain", "lin_plain", &plain);
    // Another harness's empty list is none of this pass's business.
    store_rows(
        &store,
        "pi",
        "lin_pi",
        &[Stored {
            row: rows[1].row.clone(),
            parts: json!([]),
            held: true,
        }],
    );
    store
        .db
        .with_conn(|c| {
            c.execute_batch(
                "UPDATE harness_runner_display_rules SET applied=4;
                 UPDATE harness_runner_media_backfill_totals SET finished=1;",
            )
        })
        .unwrap();
    let before = (version(&store, "oc2"), version(&store, "plain"));

    assert_eq!(store.raise_history_for_display_rules(2).unwrap(), 0);
    let named: Vec<(String, String)> = candidates(&store);
    let expected: Vec<(String, String)> = [
        ("oc2", "msg_01"),
        ("oc2", "msg_02"),
        ("oc2", "msg_03"),
        ("oc2", "msg_04"),
        ("oc2", "msg_05"),
        ("oc2", "msg_06"),
        ("oc2", "msg_07"),
        ("oc2", "msg_09"),
        ("plain", "msg_07"),
        ("plain", "msg_09"),
    ]
    .into_iter()
    .map(|(session, mid)| (session.to_owned(), mid.to_owned()))
    .collect();
    assert_eq!(named, expected, "the start named other messages");
    assert_eq!(queued(&store), ["oc2", "plain"]);
    assert_eq!(
        (version(&store, "oc2"), version(&store, "plain")),
        before,
        "the start raised a session it hasn't checked"
    );
    assert_eq!(store.settle_media_backfill().unwrap(), Settled::Pending);

    for (reference, rows) in [("oc2", &rows), ("plain", &plain)] {
        run_pass(&store, reference, &bodies(rows));
    }
    let codec =
        crate::runner::store::entry_codec::for_harness(crate::runner::host::OPENCODE2).unwrap();
    for (index, stored) in rows.iter().enumerate() {
        let ordinal = index as u64 + 1;
        let parts = record_parts(&store, "oc2", "lin_oc2", ordinal);
        assert_eq!(parts, current_parts(&stored.row), "{}", stored.row);
        // The record now passes a provider's check of the entry a read serves from it.
        let (described, _, _) = codec.describe(&stored.row, false).unwrap();
        let mut read = cortexkit_role_llm_runner::read::ReadMessage::new(
            ordinal,
            stored.row["id"].as_str().unwrap(),
            described.serve(0).unwrap(),
        );
        read.digest = Some(described.digest.clone());
        read.part_digests = Some(serde_json::from_value(parts).unwrap());
        read.check_descriptor_rows(PROFILE)
            .unwrap_or_else(|error| panic!("{error}: {}", stored.row));
    }
    assert_eq!(
        version(&store, "oc2"),
        before.0 + 1,
        "the fixed session's history version must rise exactly once"
    );
    assert_eq!(
        version(&store, "plain"),
        before.1,
        "a session with nothing to fix was raised"
    );
    assert_eq!(
        store.settle_media_backfill().unwrap(),
        Settled::Finished(Fixed {
            sessions: 1,
            messages: 6,
            media: 0,
            unread: 0
        })
    );

    // A later start names nothing and raises nothing.
    assert_eq!(store.raise_history_for_display_rules(3).unwrap(), 0);
    assert!(candidates(&store).is_empty());
    assert!(queued(&store).is_empty());
    assert_eq!(version(&store, "oc2"), before.0 + 1);
}

/// A store behind display rules 4 has both checks to run: its sessions are scanned for
/// tool-result images, and the records short of part digests are named alongside.
#[test]
fn a_store_behind_both_rules_scans_for_images_and_names_short_records() {
    let dir = tempfile::tempdir().unwrap();
    let (db, _ledger) = crate::tests::open(&dir.path().join("store.db"));
    let store = Store::open(db).unwrap();
    put_live_session(&store, "oc2", crate::runner::host::OPENCODE2);
    let rows = short_and_right_rows();
    store_rows(&store, "oc2", "lin_oc2", &rows[1..2]);
    store
        .db
        .with_conn(|c| c.execute("UPDATE harness_runner_display_rules SET applied=3", []))
        .unwrap();
    store.raise_history_for_display_rules(2).unwrap();
    assert_eq!(
        store
            .snapshot("oc2", |tx| tx.media_backfill_step())
            .unwrap(),
        Some(Step::Scan { after: None }),
        "the image scan was skipped"
    );
    assert_eq!(
        candidates(&store),
        [("oc2".to_owned(), "msg_02".to_owned())]
    );
    let before = version(&store, "oc2");
    run_pass(&store, "oc2", &bodies(&rows));
    assert_eq!(
        record_parts(&store, "oc2", "lin_oc2", 1),
        current_parts(&rows[1].row)
    );
    assert_eq!(version(&store, "oc2"), before + 1);
}

/// What the pass costs on a store of 100,000 OpenCode 2 messages, every one described
/// by a build before user rows' text and notice rows had part digests: a prompt every
/// tenth message, a notice and a model switch every thousandth, replies otherwise. It
/// prints the start's naming, each step and the whole pass, while another thread keeps
/// reading the session's descriptor records, and the longest such read.
#[test]
#[ignore = "cost measurement: run by name"]
fn part_digest_backfill_cost_on_100000_messages() {
    use std::time::{Duration, Instant};
    const MESSAGES: usize = 100_000;
    let dir = tempfile::tempdir().unwrap();
    let (db, _ledger) = crate::tests::open(&dir.path().join("store.db"));
    let store = Store::open(db).unwrap();
    put_live_session(&store, "oc2", crate::runner::host::OPENCODE2);
    let rows: Vec<Stored> = (0..MESSAGES)
        .map(|index| {
            let id = format!("msg_{index:08}");
            let created = index as u64 + 1;
            match (index % 1000, index % 10) {
                (5, _) => Stored {
                    row: json!({"id": id, "type": "synthetic", "time": {"created": created},
                        "text": format!("Notice {index}.")}),
                    parts: json!([]),
                    held: index % 2000 == 5,
                },
                (7, _) => Stored {
                    row: json!({"id": id, "type": "model-switched", "time": {"created": created},
                        "model": {"id": "m", "providerID": "p"}}),
                    parts: json!([]),
                    held: false,
                },
                (_, 0) => Stored {
                    row: json!({"id": id, "type": "user", "time": {"created": created},
                        "text": format!("Prompt {index}: {}", "words ".repeat(40))}),
                    parts: json!([]),
                    held: false,
                },
                _ => {
                    let row = json!({"id": id, "type": "assistant",
                        "time": {"created": created, "completed": created},
                        "content": [{"type": "text", "text": format!("Reply {index}.")},
                            {"type": "tool", "id": format!("call_{index}"), "name": "bash",
                             "state": {"status": "completed", "input": {"command": "ls"},
                                "content": [{"type": "text", "text": "a\nb\n"}]}}]});
                    Stored {
                        parts: current_parts(&row),
                        row,
                        held: false,
                    }
                }
            }
        })
        .collect();
    let built = Instant::now();
    store_rows(&store, "oc2", "lin_oc2", &rows);
    let build_ms = built.elapsed().as_millis();
    let bodies = bodies(&rows);
    store
        .db
        .with_conn(|c| {
            c.execute_batch(
                "UPDATE harness_runner_display_rules SET applied=4;
                 UPDATE harness_runner_media_backfill_totals SET finished=1;",
            )
        })
        .unwrap();
    let before = version(&store, "oc2");

    let started = Instant::now();
    store.raise_history_for_display_rules(2).unwrap();
    let naming = started.elapsed();
    let named = candidates(&store).len();

    let codec =
        crate::runner::store::entry_codec::for_harness(crate::runner::host::OPENCODE2).unwrap();
    let done = std::sync::atomic::AtomicBool::new(false);
    let (pass, steps, slowest_step, reads, slowest_read) = std::thread::scope(|scope| {
        let reader = scope.spawn(|| {
            let (mut reads, mut slowest) = (0u64, Duration::ZERO);
            let mut ordinal = 1u64;
            while !done.load(std::sync::atomic::Ordering::Relaxed) {
                let at = Instant::now();
                let found = store
                    .snapshot("oc2", |tx| {
                        tx.described_entry(codec, "lin_oc2", ordinal, false, None)
                    })
                    .unwrap();
                assert!(
                    found.is_some(),
                    "ordinal {ordinal} unreadable during the pass"
                );
                slowest = slowest.max(at.elapsed());
                reads += 1;
                ordinal = ordinal % MESSAGES as u64 + 1;
            }
            (reads, slowest)
        });
        let codec =
            crate::runner::store::entry_codec::for_harness(crate::runner::host::OPENCODE2).unwrap();
        let started = Instant::now();
        let (mut steps, mut slowest) = (0usize, Duration::ZERO);
        while let Some(step) = store
            .snapshot("oc2", |tx| tx.media_backfill_step())
            .unwrap()
        {
            let at = Instant::now();
            match step {
                Step::Scan { .. } => unreachable!("the image scan ran on a store past rule 4"),
                Step::Read => {
                    let batch = store
                        .snapshot("oc2", |tx| tx.media_backfill_batch(32))
                        .unwrap();
                    store
                        .write("oc2", |tx| tx.stage_media_records(codec, &batch, &bodies))
                        .unwrap();
                }
                Step::Finish => {
                    store
                        .write("oc2", |tx| tx.finish_media_backfill(7))
                        .unwrap();
                }
            }
            slowest = slowest.max(at.elapsed());
            steps += 1;
        }
        let pass = started.elapsed();
        done.store(true, std::sync::atomic::Ordering::Relaxed);
        let (reads, slowest_read) = reader.join().unwrap();
        (pass, steps, slowest, reads, slowest_read)
    });
    let fixed = match store.settle_media_backfill().unwrap() {
        Settled::Finished(fixed) => fixed,
        other => panic!("the pass didn't finish: {other:?}"),
    };
    println!(
        "PART_DIGEST_BACKFILL_COST {}",
        json!({"messages": MESSAGES, "build_ms": build_ms, "named": named,
            "naming_ms": naming.as_secs_f64() * 1e3, "steps": steps,
            "pass_ms": pass.as_secs_f64() * 1e3,
            "slowest_step_ms": slowest_step.as_secs_f64() * 1e3,
            "reads_during_pass": reads, "slowest_read_ms": slowest_read.as_secs_f64() * 1e3,
            "replaced": fixed.messages})
    );
    assert_eq!(named, 10_200);
    assert_eq!(fixed.messages, 10_100, "{fixed:?}");
    assert_eq!(version(&store, "oc2"), before + 1);
    for ordinal in [1u64, 6, 8, 11] {
        assert_eq!(
            record_parts(&store, "oc2", "lin_oc2", ordinal),
            current_parts(&rows[ordinal as usize - 1].row)
        );
    }
}
