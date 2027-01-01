//! What is served for a call after a change of harness that takes the whole chat along, leaving no
//! older messages behind in sealed files: the same as before, at every place that serves it.
use super::runs::{started, take_in};
use super::*;
use crate::bridge::shim_v4::{StepFacts, ToolCallFacts};
use crate::runner::call_identity::{ImportedCalls, Through};
use crate::runner::host::ANTIGRAVITY;
use crate::runner::store::entries::{EntryInput, SourceCheckpoint};
use crate::runner::store::harness_content::{entry_digest, HarnessContent};
use std::collections::HashMap;

/// A call id that two replies of the chat use.
const AGAIN: &str = "call_again";
/// A call that never got a result.
const OPEN: &str = "call_open";
const ELSEWHERE: &str = "runner-maple";

fn mid(n: usize) -> String {
    crate::runner::compaction::rig::mid(n)
}

/// A reply that makes the calls `ids`, and for Claude Code the message with their results. A
/// call named `call_failed` failed.
fn reply(shape: Shape, n: usize, at: u64, ids: &[&str]) -> Vec<Value> {
    let input = |id: &str| json!({"command": format!("{id} of {n}")});
    if shape == Shape::ClaudeCode {
        let calls = ids
            .iter()
            .map(|id| json!({"type":"tool_use","id":id,"name":"bash","input":input(id)}));
        let results: Vec<Value> = ids
            .iter()
            .filter(|id| **id != OPEN)
            .map(|id| {
                json!({"type":"tool_result","tool_use_id":id,"is_error":*id == "call_failed",
                    "content":[{"type":"text","text":format!("{id} said {n}")}]})
            })
            .collect();
        let mut rows = vec![json!({"id":mid(n),"type":"message","role":"assistant",
            "message":{"role":"assistant","content":calls.collect::<Vec<_>>()},
            "time":{"created":at},"model":"claude-opus-5"})];
        if !results.is_empty() {
            rows.push(json!({"id":mid(n + 1),"type":"message","role":"user",
                "message":{"role":"user","content":results},"time":{"created":at + 5}}));
        }
        return rows;
    }
    let tools = ids.iter().zip(at..).map(|(id, at)| {
        let words = json!([{"type":"text","text":format!("{id} said {n}")}]);
        let state = match *id {
            OPEN => json!({"status":"running","input":input(id)}),
            "call_failed" => json!({"status":"error","input":input(id),
                "error":{"type":"tool.error","message":"tool_not_selected"}}),
            _ => json!({"status":"completed","input":input(id),"content":words}),
        };
        let mut time = json!({"created":at,"ran":at + 1,"completed":at + 4});
        if *id == OPEN {
            time.as_object_mut().unwrap().remove("completed");
        }
        json!({"type":"tool","id":id,"name":"bash","executed":false,"state":state,"time":time})
    });
    vec![
        json!({"id":mid(n),"type":"assistant","time":{"created":at,"completed":at + 6},
        "content":tools.collect::<Vec<_>>()}),
    ]
}

/// A chat whose replies use one call id twice, with a failed call and one without a result.
fn rows(shape: Shape) -> Vec<Value> {
    let mut rows = shape.prompt(0, 1_000);
    for ids in [&[AGAIN, "call_failed"][..], &[AGAIN], &[OPEN]] {
        let n = rows.len();
        rows.extend(reply(shape, n, 1_000 + 10 * n as u64, ids));
    }
    let n = rows.len();
    rows.extend(shape.prompt(n, 1_000 + 10 * n as u64));
    let n = rows.len();
    rows.push(answer(shape, n, 1_000 + 10 * n as u64));
    rows
}

/// A harness's files, read without the harness: its messages' bodies, where the runner holds none,
/// and what Claude Code's journal reports of the calls beside them.
struct HeldFiles {
    profile: &'static str,
    bodies: HashMap<String, Value>,
    facts: HashMap<String, StepFacts>,
}

impl HarnessContent for HeldFiles {
    fn profile(&self) -> &'static str {
        self.profile
    }
    fn messages(&self, mids: &[&str]) -> Result<HashMap<String, Value>, String> {
        Ok(named(&self.bodies, mids))
    }
    fn entry_facts(&self, mids: &[&str]) -> Result<HashMap<String, StepFacts>, String> {
        Ok(named(&self.facts, mids))
    }
}

fn named<T: Clone>(all: &HashMap<String, T>, mids: &[&str]) -> HashMap<String, T> {
    let named = mids.iter().filter_map(|mid| all.get_key_value(*mid));
    named.map(|(mid, one)| (mid.clone(), one.clone())).collect()
}

impl HeldFiles {
    fn install(rig: &Rig, rows: &[Value], facts: HashMap<String, StepFacts>) {
        let bodies = rows.iter().map(|row| {
            let body = match rig.shape {
                Shape::ClaudeCode => row["message"].clone(),
                _ => row.clone(),
            };
            (row["id"].as_str().unwrap().to_owned(), body)
        });
        let files = Self {
            profile: crate::compaction::serializer_profile(rig.shape.harness()).unwrap(),
            bodies: bodies.collect(),
            facts,
        };
        let store = &rig.runner.store;
        store.install_test_reader(&rig.key, Arc::new(files));
    }
}

/// The calls of `row`, one of the source's, with whether each got a result.
fn made(row: &Value) -> Vec<(String, bool)> {
    let blocks = row["message"]["content"]
        .as_array()
        .or(row["content"].as_array());
    blocks
        .into_iter()
        .flatten()
        .filter(|block| matches!(block["type"].as_str(), Some("tool" | "tool_use")))
        .map(|block| block["id"].as_str().unwrap().to_owned())
        .map(|id| (id.clone(), id != OPEN))
        .collect()
}

/// A chat holding `rows`, whose calls the runner dispatched, each under a definition of its own.
/// The failed one never went out. `report_open` says whether Claude Code's journal reports
/// the start of the still-unanswered call.
async fn source_with(shape: Shape, rows: Vec<Value>, report_open: bool) -> Rig {
    let rig = uncut_source_of(shape, rows.clone()).await;
    let mut reported = HashMap::new();
    for (row, at) in rows.iter().zip((10_000..).step_by(100)) {
        let id = row["id"].as_str().unwrap();
        for ((call, answered), nth) in made(row).into_iter().zip(0u64..) {
            let facts: &mut StepFacts = reported.entry(id.to_owned()).or_default();
            facts.tool_calls.push(ToolCallFacts {
                call_id: call.clone(),
                started_at_ms: (call != OPEN || report_open).then_some(at),
                finished_at_ms: None,
                permission_decision: None,
            });
            if call == "call_failed" {
                continue;
            }
            let key = format!("{id}/{call}");
            let pin = format!("tp1:bash:{id}-{call}:s");
            called(&rig, &key, at + nth);
            rig.runner
                .store
                .write(&rig.key, |tx| {
                    tx.record_call_dispatch(&key, "prefrontal-core", &pin)?;
                    tx.tx.execute(
                        "UPDATE harness_runner_tool_call SET schema_pin=?3
                         WHERE session_ref=?1 AND call_key=?2",
                        rusqlite::params![rig.key, key, pin],
                    )?;
                    tx.record_call_dispatched_at(&key, at + nth)?;
                    if answered {
                        let answer = json!({"outcome":"completed"});
                        tx.settle_tool_call(&key, "incarnation", 1, &answer, at + 50 + nth)?;
                    }
                    Ok(())
                })
                .unwrap();
        }
    }
    if shape == Shape::ClaudeCode {
        HeldFiles::install(&rig, &rows, reported);
    }
    rig
}

async fn source(shape: Shape) -> Rig {
    source_with(shape, rows(shape), true).await
}

/// Put on the stage what a move publishes for its destination.
fn publish(rig: &Rig, moved: &Output) {
    let spool = &moved.finished.list.messages;
    spool
        .publish_display(&rig.runner.store, &rig.key, || {})
        .unwrap();
}

/// The chat after `moved`, with the history that its new harness serves taken in.
async fn there(to: Shape, moved: &Output) -> Rig {
    let rig = started(to, moved).await;
    publish(&rig, moved);
    for rows in moved.rows.chunks(2) {
        take_in(&rig, rows).await;
    }
    make_movable(&rig);
    rig
}

/// The chat after `moved` to Antigravity. No rig stands in for that agent, and reads need none.
async fn at_antigravity(moved: &Output) -> Rig {
    let mut rig = Rig::new(Shape::Opencode2, Vec::new()).await;
    let mut session = rig.runner.session(&rig.key).unwrap().unwrap();
    rig.provider.identity.harness = ANTIGRAVITY.into();
    rig.key = rig.provider.session_ref().unwrap();
    session.harness = ANTIGRAVITY.into();
    session.launch.session_ref = rig.key.clone();
    session.lineage = "lin_move_steps".into();
    session.lineage_generation = 1;
    // It rests, so a read asks no agent for anything.
    session.parked = true;
    session.ended_reason = Some("ended".into());
    let profile = crate::compaction::serializer_profile(ANTIGRAVITY).unwrap();
    // The reader of the agent's database gives every step the digest of its row.
    let mut rows = moved.rows.clone();
    for row in &mut rows {
        row["stepDigest"] = json!("digest");
    }
    let stored: Vec<(String, String, String)> = rows
        .iter()
        .map(|row| {
            let id = row["id"].as_str().unwrap().to_owned();
            (id, row.to_string(), entry_digest(row))
        })
        .collect();
    let inputs: Vec<EntryInput<'_>> = stored
        .iter()
        .zip(&rows)
        .map(|((mid, raw, digest), row)| EntryInput {
            mid,
            raw,
            written_at: row["createdAt"].as_u64().unwrap(),
            role: if row["role"] == "model" {
                "assistant"
            } else {
                "user"
            },
            parent_mid: None,
            origin: "host",
            host_semantic_digest: digest,
            entry_digest: digest,
            run_id: None,
            delivered_as: None,
            anchor_mid: None,
            tag_rendered: false,
        })
        .collect();
    rig.runner
        .store
        .write(&rig.key, |tx| {
            tx.put_session(&session, 1_000_000)?;
            tx.create_lineage(&session.lineage)?;
            let source = SourceCheckpoint::default();
            tx.append_entries_as(profile, &session.lineage, &inputs, source)?;
            for message in moved.finished.list.messages.beside().unwrap() {
                // This rig stands in for an already-started Antigravity conversation.
                tx.tx.execute(
                    "INSERT INTO harness_runner_moved_message
                    (session_ref,mid,written_at,beside) VALUES (?1,?2,?3,?4)",
                    rusqlite::params![
                        rig.key,
                        message.mid,
                        i64::try_from(message.written_at).unwrap(),
                        message
                            .beside
                            .map(|facts| serde_json::to_string(&facts).unwrap())
                    ],
                )?;
            }
            Ok(())
        })
        .unwrap();
    publish(&rig, moved);
    rig
}

/// `calls`, with the runner that made each key. A session leaves its own runner's name out, and
/// every later session names it, because there the call came from elsewhere.
fn brought(mut calls: Vec<Value>) -> Vec<Value> {
    let replies = calls.iter_mut().filter_map(Value::as_object_mut);
    let facts = replies.flat_map(|reply| reply.values_mut());
    let facts = facts.filter_map(Value::as_array_mut).flatten();
    for members in facts.filter_map(Value::as_object_mut) {
        if members.contains_key("call_key") {
            let own = json!("thalamus-harness");
            members.entry("call_carrier").or_insert(own);
        }
    }
    calls
}

/// Everything that `session.read` and `session.history` serve for the calls of each reply. What
/// is left out is the harness's own: where the call stands in the message, and how the harness
/// names the tool.
async fn calls(rig: &Rig) -> Vec<Value> {
    let params = json!({"from_ordinal":1,"limit":100,"include_display_facts":true});
    let read = self::read(rig, "session.read", params).await.unwrap();
    let params = json!({"from_ordinal":1,"limit":100,"form":"display"});
    let history = self::read(rig, "session.history", params).await.unwrap();
    let list = |page: &Value| page["messages"].as_array().unwrap().clone();
    let (rows, shown) = (list(&read), list(&history));
    assert_eq!(rows.len(), shown.len());
    let mut replies = Vec::new();
    for (row, shown) in rows.iter().zip(&shown) {
        assert_eq!(row["mid"], shown["mid"]);
        let without = |list: &Value, names: &[&str]| -> Vec<Value> {
            let calls = list.as_array().into_iter().flatten().cloned();
            calls
                .map(|mut call| {
                    let members = call.as_object_mut().unwrap();
                    names.iter().for_each(|name| drop(members.remove(*name)));
                    call
                })
                .collect()
        };
        let parts = shown["row"]["parts"]
            .as_array()
            .or(shown["parts"].as_array())
            .unwrap();
        let parts = parts.iter().filter(|part| part["type"] == "tool_call");
        let parts = json!(parts.collect::<Vec<_>>());
        let mut entries = without(&parts, &["part", "name"]);
        // OpenCode 2 has the arguments of a call that its import left without a result as text.
        for entry in &mut entries {
            let mut arguments = entry["arguments"].take();
            while let Value::String(text) = arguments {
                arguments = serde_json::from_str(&text).unwrap();
            }
            entry["arguments"] = arguments;
        }
        let attribution = without(&row["tool_calls"], &[]);
        assert_eq!(attribution.len(), entries.len(), "{row}");
        if !entries.is_empty() {
            replies.push(json!({
                "tool_calls": attribution,
                "tool_times": without(&row["tool_times"], &["name"]),
                "entries": entries,
            }));
        }
    }
    replies
}

/// The source says something about each call that its next harness can't know.
fn assert_told(case: &str, calls: &[Value]) {
    assert_eq!(calls.len(), 3, "{case}: {calls:#?}");
    let keys: Vec<&Value> = calls
        .iter()
        .flat_map(|reply| reply["tool_calls"].as_array().unwrap())
        .map(|call| &call["call_key"])
        .collect();
    assert_eq!(keys.len(), 4, "{case}");
    assert!(keys.iter().all(|key| key.is_string()), "{case}: {keys:?}");
    assert_ne!(keys[0], keys[2], "{case}: one id, but two calls");
    let entries: Vec<&Value> = calls
        .iter()
        .flat_map(|reply| reply["entries"].as_array().unwrap())
        .collect();
    let pinned = entries.iter().filter(|call| call["schema_pin"].is_string());
    assert_eq!(pinned.count(), 3, "{case}: {entries:#?}");
    let timed = entries.iter().filter(|call| call["started_at"].is_u64());
    assert!(timed.count() >= 3, "{case}: {entries:#?}");
    assert_eq!(entries[3]["finished_at"], Value::Null, "{case}");
}

const BETWEEN: [(Shape, Direction, Shape); 2] = [
    (Shape::Opencode2, Direction::ToClaude, Shape::ClaudeCode),
    (Shape::ClaudeCode, Direction::ToOpenCode, Shape::Opencode2),
];

/// Every place serves a call after the change exactly as before it, and again on the way back.
#[tokio::test]
async fn harness_move_without_a_border_keeps_what_every_call_says_there_and_back() {
    for (shape, direction, to) in BETWEEN {
        let case = format!("{shape:?} to {to:?}");
        let rig = source(shape).await;
        let before = brought(calls(&rig).await);
        assert_told(&case, &before);

        let went = moved(&rig, direction, None).await.unwrap();
        let next = there(to, &went).await;
        assert_eq!(calls(&next).await, before, "{case}");

        let (_, home, _) = BETWEEN.into_iter().find(|(from, ..)| *from == to).unwrap();
        let back = moved(&next, home, None).await.unwrap();
        let last = there(shape, &back).await;
        assert_eq!(calls(&last).await, before, "{case} and back");
    }
}

/// The agent stores `bash` as `mcp_thalamus_bash`, so a read still gives the tool's plain name
/// beside the call. Everything else is what the chat's earlier harnesses served.
#[tokio::test]
async fn harness_move_without_a_border_keeps_what_every_call_says_at_antigravity() {
    for (shape, direction, to) in BETWEEN {
        let rig = source(shape).await;
        let before = brought(calls(&rig).await);
        let straight = moved(&rig, Direction::ToAntigravity, None).await.unwrap();
        let there = there(to, &moved(&rig, direction, None).await.unwrap()).await;
        let second = moved(&there, Direction::ToAntigravity, None).await.unwrap();
        for (case, went) in [("at once", straight), ("by way of another", second)] {
            let case = format!("{shape:?} to Antigravity {case}");
            let steps = at_antigravity(&went).await;
            assert_eq!(calls(&steps).await, before, "{case}");
            let params = json!({"from_ordinal":1,"limit":100,"include_display_facts":true});
            let page = read(&steps, "session.read", params).await.unwrap();
            let rows = page["messages"].as_array().unwrap();
            let times = rows.iter().filter_map(|row| row["tool_times"].as_array());
            let times: Vec<&Value> = times.flatten().collect();
            assert!(times.iter().all(|time| time["name"] == "bash"), "{times:?}");
        }
    }
}

/// A call that another runner made keeps that one's name through every change.
#[tokio::test]
async fn harness_move_without_a_border_keeps_the_first_runner_of_a_call() {
    for (shape, direction, to) in BETWEEN {
        let case = format!("{shape:?} to {to:?}");
        let rig = source(shape).await;
        let last = rows(shape).len();
        rig.rewrite(|session| {
            session.imported_calls = vec![ImportedCalls {
                carrier: ELSEWHERE.into(),
                through: Some(Through {
                    mid: mid(last - 1),
                    ordinal: last as u64,
                    written_at: u64::MAX / 2,
                }),
                keys: BTreeMap::new(),
            }];
        });
        let before = calls(&rig).await;
        let named = |calls: &[Value]| {
            let text = json!(calls).to_string();
            (
                text.matches(ELSEWHERE).count(),
                text.matches("call_key").count(),
            )
        };
        let (carriers, keys) = named(&before);
        assert_eq!(carriers, keys, "{case}: {before:#?}");
        let next = there(to, &moved(&rig, direction, None).await.unwrap()).await;
        assert_eq!(calls(&next).await, before, "{case}");
        let (_, home, _) = BETWEEN.into_iter().find(|(from, ..)| *from == to).unwrap();
        let back = moved(&next, home, None).await.unwrap();
        assert_eq!(
            calls(&there(shape, &back).await).await,
            before,
            "{case} and back"
        );
    }
}

/// A staged Claude Code move gives both calls their own part without changing the source.
#[tokio::test]
async fn sealed_import_stages_duplicate_call_ids_without_changing_the_sources_facts() {
    let shape = Shape::Opencode2;
    let mut rows = shape.prompt(0, 1_000);
    rows.extend(reply(shape, 1, 1_010, &["call_twin", "call_twin"]));
    rows.push(answer(shape, 2, 1_020));
    let rig = source_with(shape, rows, true).await;
    let before = brought(calls(&rig).await);
    let times = &before[0]["tool_times"];
    assert_ne!(times[0]["started_at"], times[1]["started_at"], "{times}");
    rig.runner
        .store
        .write(&rig.key, |tx| {
            tx.tx.execute(
                "DELETE FROM harness_runner_run WHERE session_ref=?1",
                [&rig.key],
            )?;
            tx.tx.execute(
                "DELETE FROM harness_runner_send WHERE session_ref=?1",
                [&rig.key],
            )?;
            Ok(())
        })
        .unwrap();
    let root = crate::tests::module_data_dir();
    rig.rewrite(|session| session.project_root = root.path().to_str().unwrap().to_owned());
    rig.runner.set_harness_move_root(root.path().to_owned());
    let request = MoveFixture {
        session_ref: rig.key.clone(),
        to: HARNESS.into(),
        model: target_model(),
        session_name: Some("duplicate-calls".into()),
        through_mid: None,
        border: None,
    };
    let (head, intent, _, _) = record_sealed(&rig.runner, Direction::ToClaude, &request).unwrap();
    let files = Files::new(root.path(), &intent, hosts());
    rig.runner
        .stage_translation(&files, &head, &rig.key, &intent)
        .await
        .unwrap();
    let bytes = std::fs::read(&files.staged_file).unwrap();
    let rows = journal_rows(&bytes);
    let blocks = || {
        rows.iter()
            .flat_map(|row| row["message"]["content"].as_array().into_iter().flatten())
    };
    let ids: Vec<_> = blocks()
        .filter(|block| block["type"] == "tool_use")
        .map(|block| &block["id"])
        .collect();
    assert_eq!(ids.len(), 2);
    assert_eq!(ids[0], "call_twin");
    assert_ne!(ids[1], ids[0]);
    let answers: Vec<_> = blocks()
        .filter(|block| block["type"] == "tool_result")
        .map(|block| &block["tool_use_id"])
        .collect();
    assert_eq!(answers, ids);
    assert!(!files.file.as_ref().unwrap().exists() && !files.list.exists());
    assert_eq!(
        rig.runner
            .abort_translation(Abort {
                session_ref: rig.key.clone()
            })
            .await
            .unwrap(),
        json!({"aborted":true})
    );
    assert!(!files.staged_file.exists() && !files.staged_list.exists() && !files.spool.exists());
    assert_eq!(brought(calls(&rig).await), before);
    read(
        &rig,
        "session.send",
        json!({"send_id":"after-abort","prompt":"Continue here"}),
    )
    .await
    .unwrap();
}

/// The facts of the calls go along when the chat then moves to another computer.
#[tokio::test]
async fn a_moved_chats_calls_say_the_same_on_another_computer() {
    for (shape, direction, to) in BETWEEN {
        let case = format!("{shape:?} to {to:?}");
        let rig = source(shape).await;
        let before = brought(calls(&rig).await);
        let went = moved(&rig, direction, None).await.unwrap();
        let next = there(to, &went).await;
        // The run of the rig's own first send isn't this chat's, and nothing here looks after the
        // output references that the intake left to resolve.
        next.runner
            .store
            .write(&next.key, |tx| {
                for table in [
                    "harness_runner_run",
                    "harness_runner_send",
                    "harness_runner_output_ref_request",
                ] {
                    let own = format!("DELETE FROM {table} WHERE session_ref=?1");
                    tx.tx.execute(&own, [&next.key])?;
                }
                Ok(())
            })
            .unwrap();
        let session = next.runner.session(&next.key).unwrap().unwrap();
        let bytes = next
            .runner
            .store
            .read(&next.key, |tx| {
                Ok(runner_snapshot::snapshot(tx.tx, &next.key))
            })
            .unwrap()
            .unwrap();

        let mut other = Rig::new(to, Vec::new()).await;
        assert_eq!(other.key, next.key);
        other
            .runner
            .store
            .write(&next.key, |tx| {
                // The rig's own chat goes: the computer doesn't know this one yet.
                let mut tables = tx.tx.prepare(
                    "SELECT m.name FROM sqlite_master m, pragma_table_info(m.name) c
                     WHERE m.type='table' AND c.name='session_ref'",
                )?;
                let tables: Vec<String> = tables
                    .query_map([], |row| row.get(0))?
                    .collect::<Result<_, _>>()?;
                for table in tables {
                    let own = format!("DELETE FROM {table} WHERE session_ref=?1");
                    tx.tx.execute(&own, [&next.key])?;
                }
                runner_snapshot::apply(tx.tx, &bytes).unwrap();
                tx.put_session(&session, 1_000_000)?;
                let taken = runner_snapshot::take_pending(tx.tx, &next.key);
                assert!(taken.unwrap_or_else(|error| panic!("{case}: {error:?}")));
                Ok(())
            })
            .unwrap();
        other.restart();
        // The other computer got the harness's files along with the runner's facts.
        HeldFiles::install(&other, &went.rows, HashMap::new());
        for rows in went.rows.chunks(2) {
            take_in(&other, rows).await;
        }
        assert_eq!(calls(&other).await, before, "{case}");
    }
}

/// `session.export` lists the calls that a read lists, with the same facts.
#[tokio::test]
async fn a_moved_chats_export_lists_its_calls_as_a_read_serves_them() {
    for (shape, direction, to) in BETWEEN {
        let case = format!("{shape:?} to {to:?}");
        let rig = source(shape).await;
        let listed = |calls: &[Value]| -> Vec<Value> {
            let times = calls
                .iter()
                .filter_map(|reply| reply["tool_times"].as_array());
            times.flatten().cloned().collect()
        };
        let before = listed(&brought(calls(&rig).await));
        assert!(before.len() >= 3, "{case}: {before:#?}");
        let next = there(to, &moved(&rig, direction, None).await.unwrap()).await;
        let session = next.runner.session(&next.key).unwrap().unwrap();
        let exported = next.runner.export_calls(&next.key, &session).await.unwrap();
        let exported: Vec<Value> = exported
            .into_iter()
            .map(|mut call| {
                let mid = call.as_object_mut().unwrap().remove("mid").unwrap();
                assert!(went_to(&next, mid.as_str().unwrap()), "{case}: {mid}");
                call
            })
            .collect();
        assert_eq!(exported, before, "{case}");
    }
}

fn went_to(rig: &Rig, mid: &str) -> bool {
    let rows = rig.host.rows.lock().unwrap();
    rows.iter().any(|row| row["id"] == mid)
}

/// Claude Code's history is announced as it is taken in, brought calls included. An event names
/// such a call as the pages do.
#[tokio::test]
async fn a_live_event_names_a_brought_call_as_the_pages_do() {
    let rig = source(Shape::Opencode2).await;
    let before = brought(calls(&rig).await);
    let went = moved(&rig, Direction::ToClaude, None).await.unwrap();
    let next = there(Shape::ClaudeCode, &went).await;
    let mut following = next
        .runner
        .subscribe(&owner_of(&next), &json!({"from":"start"}))
        .await
        .unwrap();
    let frames = next.runner.poll_later(&mut following).await.unwrap();
    let events = |kind: &str, time: &str| -> Vec<Value> {
        let events = frames.iter().map(|frame| &frame["event"]);
        events
            .filter(|event| event["type"] == kind)
            .map(|event| told(event, time))
            .collect()
    };
    fn told(call: &Value, time: &str) -> Value {
        let mut told = json!({"tool_call_id": call["tool_call_id"]});
        for name in ["call_key", "call_carrier", "schema_pin", time] {
            told[name] = call[name].clone();
        }
        told
    }
    let shown: Vec<&Value> = before
        .iter()
        .flat_map(|reply| reply["entries"].as_array().unwrap())
        .collect();
    let expected = |time: &str| -> Vec<Value> { shown.iter().map(|c| told(c, time)).collect() };
    assert_eq!(events("tool_started", "started_at"), expected("started_at"));
    // The last call never finished.
    assert_eq!(
        events("tool_finished", "finished_at"),
        expected("finished_at")[..3]
    );
}

/// Nothing that this session records or looks up for a call goes by the key that the call
/// brought along, so nothing takes it for a call that is still to be run or answered.
#[tokio::test]
async fn a_brought_key_stands_only_with_the_facts_that_reads_serve() {
    for (shape, direction, to) in BETWEEN {
        let case = format!("{shape:?} to {to:?}");
        let rig = source(shape).await;
        let before = brought(calls(&rig).await);
        let next = there(to, &moved(&rig, direction, None).await.unwrap()).await;
        let keys: Vec<String> = before
            .iter()
            .flat_map(|reply| reply["tool_calls"].as_array().unwrap())
            .map(|call| call["call_key"].as_str().unwrap().to_owned())
            .collect();
        next.runner
            .store
            .read(&next.key, |tx| {
                let mut tables = tx.tx.prepare(
                    "SELECT m.name FROM sqlite_master m, pragma_table_info(m.name) c
                     WHERE m.type='table' AND c.name='call_key'",
                )?;
                let tables: Vec<String> = tables
                    .query_map([], |row| row.get(0))?
                    .collect::<Result<_, _>>()?;
                assert!(tables.len() > 5, "{tables:?}");
                for table in tables {
                    for key in &keys {
                        let sql = format!("SELECT count(*) FROM {table} WHERE call_key=?1");
                        let rows: i64 = tx.tx.query_row(&sql, [key], |row| row.get(0))?;
                        assert_eq!(rows, 0, "{case}: {key} in {table}");
                    }
                }
                Ok(())
            })
            .unwrap();
    }
}

/// A chat that changed its harness before these facts were kept has none of them. Its calls are
/// served as this session's own, as they always were.
#[tokio::test]
async fn a_chat_that_moved_before_calls_were_kept_reads_as_it_did() {
    let rig = source(Shape::Opencode2).await;
    let went = moved(&rig, Direction::ToClaude, None).await.unwrap();
    let next = there(Shape::ClaudeCode, &went).await;
    next.runner
        .store
        .write(&next.key, |tx| {
            tx.tx
                .execute(
                    "DELETE FROM harness_runner_moved_message
                     WHERE session_ref=?1 AND json_array_length(beside,'$.facts.tool_calls') > 0",
                    [&next.key],
                )
                .map(|rows| assert_eq!(rows, 3, "one row for each reply with calls"))
        })
        .unwrap();
    let params = json!({"from_ordinal":1,"limit":100});
    let page = read(&next, "session.read", params).await.unwrap();
    let rows = page["messages"].as_array().unwrap();
    let mut seen = 0;
    for row in rows {
        for call in row["tool_calls"].as_array().unwrap() {
            let own = format!(
                "{}/{}",
                row["mid"].as_str().unwrap(),
                call["tool_call_id"].as_str().unwrap()
            );
            assert_eq!(call["call_key"], own);
            assert_eq!(call.get("call_carrier"), None);
            seen += 1;
        }
    }
    assert_eq!(seen, 4);
}

/// Claude Code didn't report one call's start, so only its display entry had the runner's record
/// of it. A sealed message is all that is left later, so it gets that record too, also when the
/// chat has moved in between.
#[tokio::test]
async fn sealing_a_moved_chat_keeps_the_record_of_a_call_its_harness_never_reported() {
    let rig = source_with(Shape::ClaudeCode, rows(Shape::ClaudeCode), false).await;
    let before = brought(calls(&rig).await);
    let open = before[2]["entries"][0].clone();
    assert_eq!(before[2]["tool_times"], json!([]));
    assert!(open["schema_pin"].is_string() && open["started_at"].is_u64());
    let went = moved(&rig, Direction::ToOpenCode, None).await.unwrap();
    let next = there(Shape::Opencode2, &went).await;
    let history = next.runner.closed_history(&next.key).await.unwrap();
    let reply = went
        .rows
        .iter()
        .position(|row| row["content"][0]["id"] == OPEN)
        .unwrap() as u64;
    let page = next
        .runner
        .closed_page(&history, reply + 1, 1, usize::MAX, None)
        .await
        .unwrap();
    let times = &page.messages[0].facts["tool_times"];
    for name in ["call_key", "schema_pin", "started_at"] {
        assert_eq!(times[0][name], open[name], "{times}");
    }
    assert_eq!(times[0]["call_carrier"], "thalamus-harness");
}
