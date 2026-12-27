//! A long history taken in from the server in batches stores what the same history taken
//! in one message at a time does.
use super::*;
use crate::runner::stand_in::{fixture, owner, Fixture};
use crate::runner::tests::send;
use serde_json::json;
use std::collections::BTreeMap;

const LINE: &str = "lin_history";
/// When the runner took the chat over, by the messages' own times.
const HOSTED: u64 = 1_000_000;

/// A session on an empty history line, a head when `head`, whose host is idle.
async fn session(head: bool) -> (Fixture, String) {
    let f = fixture();
    let key = owner().session_ref().unwrap();
    f.call(&owner(), "session.send", send("hello", "a"))
        .await
        .unwrap();
    f.handover_finished(&key).await;
    f.host.answer(&f.host.only(), "done");
    f.observe(&key).await;
    let mut session = f.runner.session(&key).unwrap().unwrap();
    session.lineage = LINE.into();
    session.head = head;
    session.hosted_since = Some(HOSTED);
    f.runner
        .store
        .write(&key, |tx| {
            tx.create_lineage(LINE)?;
            tx.put_session(&session, 1)
        })
        .unwrap();
    (f, key)
}

/// `count` rows whose first was written at `at`: prompts, replies of several steps with
/// tool calls, replies that name a part number, a reply cut by its provider, one its
/// server never finished, and rows the runner stores nothing of.
fn history(count: usize, at: u64) -> Vec<Value> {
    (0..count)
        .map(|n| {
            let id = format!("msg_{n:06}");
            let created = at + 10 * n as u64;
            let reply = |content: Value, finish: &str| {
                json!({"id": id, "type": "assistant", "finish": finish,
                    "time": {"created": created, "completed": created + 5},
                    "model": {"providerID": "anthropic", "id": "claude-opus-4-5"},
                    "tokens": {"input": 12 + n, "output": 30, "reasoning": 0,
                        "cache": {"read": n, "write": 1}},
                    "content": content})
            };
            match n % 7 {
                0 => json!({"id": id, "type": "user", "time": {"created": created},
                    "text": format!("prompt {n} {}", "p".repeat(n % 400))}),
                1 => {
                    let status = if n % 2 == 0 { "completed" } else { "error" };
                    reply(
                        json!([{"type": "text", "text": format!("step {n}")},
                            {"type": "tool", "id": format!("call_{n}"), "name": "read",
                            "state": {"status": status, "input": {"path": "a"},
                                "content": [{"type": "text", "text": "t".repeat(n)}],
                                "error": {"message": "no such file"}},
                            "time": {"created": created, "ran": created + 1, "completed": created + 2}}]),
                        "tool-calls",
                    )
                }
                2 => reply(
                    json!([{"type": "reasoning", "text": "hm"},
                        {"type": "text", "text": format!("answer {n}, see §3§")}]),
                    "stop",
                ),
                3 => json!({"id": id, "type": "model-switched", "time": {"created": created}}),
                4 => json!({"id": id, "type": "user", "time": {"created": created},
                    "text": format!("again {n}")}),
                5 if n % 3 == 0 => {
                    let mut row = reply(json!([{"type": "text", "text": "cut"}]), "error");
                    row["error"] = json!({"type": "unknown", "message": "the provider failed"});
                    row
                }
                5 if n % 3 == 1 => {
                    let mut row = reply(json!([{"type": "text", "text": "never ended"}]), "stop");
                    row["time"].as_object_mut().unwrap().remove("completed");
                    row.as_object_mut().unwrap().remove("finish");
                    row
                }
                _ => reply(
                    json!([{"type": "text", "text": format!("reply {n}")}]),
                    "stop",
                ),
            }
        })
        .collect()
}

/// The rows, with the server that wrote them gone.
async fn take_in(f: &Fixture, key: &str, rows: Vec<Value>) -> Stored {
    ingest(
        &f.runner,
        key,
        LINE,
        rows,
        f.runner.dispatch_mark(),
        Some(u64::MAX),
        |_, _| Ok(()),
    )
    .await
    .unwrap()
}

/// Every row the store holds of the session, by table, without what names a moment of the
/// test itself or counts its writes: the time a run or a record was written, a random id
/// and the numbers of the event log's and transport's writes.
fn stored(f: &Fixture) -> BTreeMap<String, Vec<String>> {
    fn plain(value: &mut Value) {
        match value {
            Value::Object(fields) => {
                for moment in ["started_at", "ended_at", "_order", "at_ms", "last_activity"] {
                    if fields
                        .get(moment)
                        .is_some_and(|at| at.as_u64() > Some(1 << 40))
                    {
                        fields.remove(moment);
                    }
                }
                fields.remove("incarnation");
                fields.values_mut().for_each(plain);
            }
            Value::Array(items) => items.iter_mut().for_each(plain),
            _ => {}
        }
    }
    f.store
        .with_read(|conn| {
            let tables = conn
                .prepare("SELECT name FROM sqlite_master WHERE type='table' ORDER BY name")?
                .query_map([], |row| row.get::<_, String>(0))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            let mut all = BTreeMap::new();
            for table in tables {
                let mut query = conn.prepare(&format!("SELECT * FROM \"{table}\""))?;
                let columns: Vec<String> = query.column_names().map(str::to_owned).collect();
                if !columns.iter().any(|column| column == "session_ref") {
                    continue;
                }
                let mut rows = query.query([])?;
                let mut found = Vec::new();
                while let Some(row) = rows.next()? {
                    let mut shown = Vec::new();
                    for (at, column) in columns.iter().enumerate() {
                        if matches!(column.as_str(), "updated_at" | "wal_seq" | "sub_index") {
                            continue;
                        }
                        if table == "harness_runner_window_transport" && column == "seq" {
                            continue;
                        }
                        use rusqlite::types::Value as Sql;
                        shown.push(match row.get::<_, Sql>(at)? {
                            Sql::Text(text) => match serde_json::from_str::<Value>(&text) {
                                Ok(mut value) => {
                                    plain(&mut value);
                                    format!("{column}={value}")
                                }
                                Err(_) => format!("{column}={text}"),
                            },
                            other => format!("{column}={other:?}"),
                        });
                    }
                    found.push(shown.join(" "));
                }
                // The log's rows are compared in their order, every other table's as a set.
                if table != "harness_runner_event" {
                    found.sort();
                }
                all.insert(table, found);
            }
            Ok(all)
        })
        .unwrap()
}

fn assert_same(batched: &Fixture, single: &Fixture) {
    let (batched, single) = (stored(batched), stored(single));
    assert_eq!(
        batched.keys().collect::<Vec<_>>(),
        single.keys().collect::<Vec<_>>()
    );
    let mut differ = Vec::new();
    for (table, rows) in &batched {
        let other = &single[table];
        if let Some((row, expected)) = rows.iter().zip(other).find(|(row, other)| row != other) {
            differ.push(format!("{table}\n  {row}\n  {expected}"));
        } else if rows.len() != other.len() {
            differ.push(format!("{table}: {} and {} rows", rows.len(), other.len()));
        }
    }
    assert!(differ.is_empty(), "{}", differ.join("\n"));
}

/// A history typed before the runner took the chat over: no turn of it is a run.
#[tokio::test]
async fn a_history_in_batches_stores_what_one_message_at_a_time_does() {
    let rows = history(700, 1_000);
    let (batched, key) = session(true).await;
    let writes = batched.runner.store.write_transactions();
    let stored = take_in(&batched, &key, rows.clone()).await;
    assert!(stored.wrote);
    assert!(stored.stopped_at.is_none());
    let writes = batched.runner.store.write_transactions() - writes;
    assert!(
        writes < rows.len() as u64,
        "{writes} writes for {} rows",
        rows.len()
    );

    let (single, _) = session(true).await;
    for row in rows {
        take_in(&single, &key, vec![row]).await;
    }
    assert_same(&batched, &single);
}

/// Turns the messages' times put after the runner took the chat over are runs of the
/// person's, each with its own replies, however the batches cut the history.
#[tokio::test]
async fn turns_typed_since_get_the_same_runs_in_batches_as_one_at_a_time() {
    let rows = history(300, HOSTED - 500);
    let (batched, key) = session(true).await;
    take_in(&batched, &key, rows.clone()).await;
    let (single, _) = session(true).await;
    for row in rows {
        take_in(&single, &key, vec![row]).await;
    }
    let runs = batched.runner.entry_runs(&key);
    assert!(runs.iter().filter(|(_, run)| run.is_some()).count() > 150);
    assert_eq!(runs, single.runner.entry_runs(&key));
}

/// A prompt that opens a batch starts a run of its own when the batch before it ended with
/// its turn over, also when no observation ended that turn's run in between.
#[tokio::test]
async fn a_prompt_after_a_batch_that_ended_a_turn_starts_its_own_run() {
    let (f, key) = session(true).await;
    let prompt = |id: &str, created: u64| json!({"id": id, "type": "user", "text": "go", "time": {"created": created}});
    let answer = |id: &str, created: u64| {
        json!({"id": id, "type": "assistant", "finish": "stop",
            "time": {"created": created, "completed": created + 5},
            "content": [{"type": "text", "text": "done"}]})
    };
    let so_far = ReadSoFar::default();
    for (rows, then) in [
        (
            [prompt("msg_1", HOSTED), answer("msg_2", HOSTED + 10)],
            Then::MoreOfTheTurn,
        ),
        (
            [prompt("msg_3", HOSTED + 20), answer("msg_4", HOSTED + 30)],
            Then::End,
        ),
    ] {
        let batch = Batch {
            historical: false,
            lineage: LINE.into(),
            base: None,
            messages: rows
                .into_iter()
                .map(|row| message(row).unwrap().0)
                .collect(),
            steps: Vec::new(),
            refusal: None,
        };
        let part = PartOfRead {
            order: None,
            so_far: &so_far,
            then,
        };
        let read_at = f.runner.dispatch_mark();
        f.runner
            .batch_of_read(&key, batch, read_at, part)
            .await
            .unwrap();
    }
    let runs: Vec<_> = f
        .runner
        .entry_runs(&key)
        .into_iter()
        .map(|(_, run)| run.expect("a turn typed since is a run"))
        .collect();
    assert_eq!((&runs[0], &runs[2]), (&runs[1], &runs[3]));
    assert_ne!(runs[0], runs[2]);
}

#[test]
fn a_batch_is_bounded_by_rows_bytes_and_the_time_the_last_one_took() {
    let ms = std::time::Duration::from_millis;
    let mut pace = Pace::default();
    let small = vec![1_000; 10_000];
    assert_eq!(pace.next(&small), FIRST_BATCH);
    pace.took(FIRST_BATCH, ms(1));
    assert_eq!(pace.next(&small), 2 * FIRST_BATCH, "it grows by steps");
    pace.took(2 * FIRST_BATCH, 2 * BATCH_TIME);
    assert_eq!(pace.next(&small), FIRST_BATCH);
    pace.took(FIRST_BATCH, 100 * BATCH_TIME);
    assert_eq!(pace.next(&small), 1, "a very slow store still goes on");
    for _ in 0..20 {
        pace.took(1, ms(0));
    }
    assert_eq!(pace.next(&small), BATCH);
    assert_eq!(pace.next(&small[..7]), 7);
    assert_eq!(pace.next(&vec![BATCH_BYTES / 4; 100]), 4);
    assert_eq!(pace.next(&[3 * BATCH_BYTES, 1]), 1, "a long message alone");
}

/// A chat longer than one read's budget that the runner stores nothing of: after the first
/// read reached its bound, the driver starts at the oldest message, without listing the
/// rest of the chat to look for a stored message there can't be.
#[tokio::test]
async fn a_long_chat_with_nothing_stored_is_not_listed_to_its_start_first() {
    const ROWS: usize = super::super::fetch_budget::INTAKE_ROWS + 2_000;
    let (f, key) = session(true).await;
    // The fixture's session took its first prompt in; an imported chat's took none.
    f.store
        .with_conn(|conn| conn.execute("DELETE FROM harness_runner_message_index", []))
        .unwrap();
    assert!(f.runner.never_stored_a_message(&key).unwrap());
    let mut record = f.runner.session(&key).unwrap().unwrap();
    record.history_intake_open = true;
    f.runner
        .store
        .write(&key, |tx| tx.put_session(&record, f.runner.now()))
        .unwrap();
    assert!(f.runner.begin_intake(&key));
    let hosted = TestDriver::hosting(&f.runner, &key);
    // Most rows are ones the runner stores nothing of, which keeps the test short.
    let row = |n: usize| {
        let kind = if n.is_multiple_of(500) {
            "user"
        } else {
            "model-switched"
        };
        json!({"id": format!("msg_{n:06}"), "type": kind, "text": "prompt",
            "time": {"created": 1_000 + n}})
    };
    let listed = Arc::new(Mutex::new(Vec::new()));
    let seen = listed.clone();
    let fake = super::super::prompt_tests::server_replying(1_000, false, false, move |request| {
        let query = |name: &str| {
            let (_, rest) = request.split_once(&format!("{name}="))?;
            Some(rest.split(['&', ' ']).next().unwrap().to_owned())
        };
        if !request.contains("/message?") {
            return (200, json!({"data": {}}));
        }
        let (order, from) = match query("cursor") {
            Some(cursor) => {
                let (order, from) = cursor.split_once('-').expect("a cursor of this server's");
                (order.to_owned(), from.parse().unwrap())
            }
            None => (query("order").unwrap(), 0),
        };
        let limit: usize = query("limit").unwrap().parse().unwrap();
        let through = (from + limit).min(ROWS);
        let rows: Vec<Value> = (from..through)
            .map(|n| row(if order == "asc" { n } else { ROWS - 1 - n }))
            .collect();
        seen.lock().unwrap().push((order.clone(), from, rows.len()));
        let next = (through < ROWS).then(|| format!("{order}-{through}"));
        (200, json!({"data": rows, "cursor": {"next": next}}))
    })
    .await;
    assert!(hosted.driver.event_client.set(fake.client.clone()).is_ok());
    let first = Box::pin(hosted.driver.pass(&hosted.native, true))
        .await
        .unwrap();
    assert!(first.more_history);
    assert!(
        f.runner.session(&key).unwrap().unwrap().history_intake_open,
        "a read budget is not the end of the history"
    );
    Box::pin(hosted.driver.bring_in(&hosted.native))
        .await
        .unwrap();
    assert!(
        !f.runner.session(&key).unwrap().unwrap().history_intake_open,
        "the last batch closes intake"
    );
    f.runner.end_intake(&key).await;
    for n in [0, 500, ROWS - 500] {
        let mid = format!("msg_{n:06}");
        assert!(f.runner.message_stored(&key, &mid).unwrap(), "{mid}");
    }
    let listed = listed.lock().unwrap().clone();
    let first_up = listed
        .iter()
        .position(|(order, ..)| order == "asc")
        .expect("the chat is read from its oldest message");
    assert_eq!(listed[first_up].1, 0);
    let down: usize = listed[..first_up].iter().map(|(.., rows)| rows).sum();
    assert!(
        down <= super::super::fetch_budget::INTAKE_ROWS,
        "{down} of {ROWS} rows were listed newest first"
    );
    hosted.driver.forget(&hosted.native);
}
