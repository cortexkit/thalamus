//! The stored run summaries, page-local deliveries and entry indexes against the
//! full-history readers they replaced, and the cost controls proving that the page,
//! summary and newest-assistant readers visit only what they serve.
//!
//! The `full_*` functions below are those earlier readers, kept here as the reference:
//! each one loads the whole lineage, every send and receipt and every run, and derives
//! attribution, deliveries, final flags and usage afresh. The production readers must
//! answer byte for byte the same.
use super::super::read::{attribute, parse_rows, Entry, Row, RunMeta, FRAME_HEADER, FRAME_LIMIT};
use super::super::store::entries::{take_visited, take_visits, EntryInput, SourceCheckpoint};
use super::*;
use crate::bridge::shim::{Edit, Field, InsertPosition};
use cortexkit_role_llm_runner::{
    delivery_order::{EntryDelivery, Mode},
    read::{ReadMode, RunAttribution, ToolCallAttribution},
    run::{FinalMessage, RunReason, RunResult, RunStatus},
};
use serde_json::value::RawValue;
use std::collections::BTreeSet;
use thalamus_harness::contract::DeliveryId;

fn key() -> String {
    owner().session_ref().unwrap()
}

fn current(f: &Fixture) -> SessionRecord {
    f.runner.session(&key()).unwrap().unwrap()
}

/// The whole current lineage, parsed, with each entry's stored time.
fn full_rows(f: &Fixture, session: &SessionRecord) -> (Vec<Row>, Vec<u64>) {
    let snapshot = f
        .runner
        .store
        .snapshot(&key(), |tx| tx.temporary_full_snapshot(&session.lineage))
        .unwrap();
    let raw = snapshot
        .history
        .iter()
        .map(|s| RawValue::from_string(s.clone()).unwrap())
        .collect();
    (parse_rows(raw), snapshot.written_at)
}

/// Run attribution recomputed from every send's receipt, as the full readers did.
fn full_attribution(f: &Fixture, session: &SessionRecord, rows: &[Row]) -> Vec<Option<String>> {
    let sends: Vec<SendRecord> = f.runner.store.read(&key(), |tx| tx.sends()).unwrap();
    let ledger = f.runner.ledger.lock().unwrap();
    let mut messages = BTreeMap::new();
    for send in sends.iter().filter(|s| s.lineage == session.lineage) {
        if let Ok(Some(receipt)) = ledger.record(&DeliveryId(send.delivery_id.clone())) {
            if let Some(metadata) = receipt.host_metadata {
                messages.insert(metadata.message_id.0, send.run_id.clone());
            }
        }
    }
    for (send, landing) in super::super::tool_result::landings(&sends, &session.lineage) {
        messages.insert(landing.entry_mid.clone(), send.run_id.clone());
    }
    attribute(rows, &messages)
}

/// The `session.read` page as the full-history reader built it. Every line starts at
/// the session's first entry, so the row at index `i` is ordinal `i + 1`.
fn full_page(f: &Fixture, mode: ReadMode<'_>, limit: usize, cap: usize) -> Result<String, Refusal> {
    let session_ref = key();
    let session = current(f);
    let (rows, written_at) = full_rows(f, &session);
    let attribution = full_attribution(f, &session, &rows);
    let head = f.runner.store.last_cursor(&session_ref).unwrap();
    let sends: Vec<SendRecord> = f.runner.store.read(&session_ref, |tx| tx.sends()).unwrap();
    let mut deliveries = BTreeMap::new();
    {
        let ledger = f.runner.ledger.lock().unwrap();
        for send in &sends {
            if let Some(landing) = send.ordered.as_ref().and_then(|o| o.tool_result.as_ref()) {
                deliveries.insert(
                    landing.entry_mid.clone(),
                    EntryDelivery::new(Mode::ToolResult).with_call_key(&landing.call_key),
                );
                continue;
            }
            if let Some(mode) = send.ordered.as_ref().and_then(|o| o.landed_as) {
                if let Ok(Some(receipt)) = ledger.record(&DeliveryId(send.delivery_id.clone())) {
                    if let Some(meta) = receipt.host_metadata {
                        deliveries.insert(meta.message_id.0, EntryDelivery::new(mode));
                    }
                }
            }
        }
    }
    let runs: Vec<RunRecord> = f.runner.store.read(&session_ref, |tx| tx.runs()).unwrap();
    let finals: BTreeMap<String, u64> = runs
        .iter()
        .filter(|r| r.terminal() && r.lineage == session.lineage)
        .filter_map(|r| {
            attribution
                .iter()
                .rposition(|a| a.as_deref() == Some(&r.run_id))
                .map(|i| (r.run_id.clone(), i as u64))
        })
        .collect();
    let encode = |index: usize| -> String {
        let row = &rows[index];
        let message: Value = serde_json::from_str(row.raw.get()).unwrap();
        // Entries are served as the host stored them.
        let served = &message;
        // The full-history oracle hashes the served blocks itself, independently of
        // the production reader's cached digest records.
        let digest = cortexkit_role_llm_runner::content_digest::content_digest(served);
        let part_digests = served["parts"]
            .as_array()
            .into_iter()
            .flatten()
            .enumerate()
            .map(|(i, part)| {
                cortexkit_role_llm_runner::read::descriptors::PartDigest::new(i.to_string(), part)
            })
            .collect();
        serde_json::to_string(&Entry {
            ordinal: index as u64 + 1,
            mid: &row.id,
            role: &row.role,
            time: &row.time,
            written_at: written_at[index],
            delivered_as: deliveries.get(&row.id).cloned(),
            tool_calls: message["parts"]
                .as_array()
                .into_iter()
                .flatten()
                .filter(|part| part["type"] == "tool")
                .filter_map(|part| {
                    part["callID"].as_str().map(|id| {
                        let mut call = ToolCallAttribution::new(id);
                        if matches!(
                            part["state"]["status"].as_str(),
                            Some("running" | "completed" | "error")
                        ) {
                            call.call_key = part["id"]
                                .as_str()
                                .filter(|key| !key.is_empty())
                                .map(str::to_owned);
                        }
                        call
                    })
                })
                .collect(),
            run: attribution[index].as_ref().map(|run_id| RunAttribution {
                run_id: run_id.clone(),
                episode: "1".into(),
                is_final: finals.get(run_id) == Some(&(index as u64)),
            }),
            rich_ui: None,
            client_message_id: None,
            sender: None,
            speaks_for: None,
            notice: false,
            notices: Vec::new(),
            tool_times: Vec::new(),
            completed_at: None,
            created_at: None,
            message: &row.raw,
            digest: Some(&digest),
            part_digests: Some(part_digests),
        })
        .unwrap()
    };
    let count = rows.len();
    let start = match mode {
        ReadMode::Tail => None,
        // 0 and 1 both mean the first entry.
        ReadMode::Range { from_ordinal } => {
            Some((from_ordinal as usize).saturating_sub(1).min(count))
        }
        ReadMode::After { mid, .. } => match rows.iter().position(|r| r.id == mid) {
            Some(index) => Some(index + 1),
            None => {
                return Err(Refusal::new(
                    errors::UNKNOWN_MID,
                    "no such message in the lineage",
                    None,
                ))
            }
        },
    };
    let order: Vec<usize> = match start {
        Some(start) => (start..count).collect(),
        None => (0..count).rev().collect(),
    };
    let mut picked: Vec<(usize, String)> = Vec::new();
    let mut bytes = 0;
    for index in order {
        if picked.len() == limit {
            break;
        }
        let size = rows[index].raw.get().len() as u64;
        if size + FRAME_HEADER > FRAME_LIMIT {
            if !picked.is_empty() {
                break;
            }
            return Err(Refusal::new(
                errors::REPLY_TOO_LARGE,
                "the message does not fit one transport frame",
                Some(
                    json!({"bytes":size + FRAME_HEADER,"limit":FRAME_LIMIT,"subject":{"kind":"message","session":session_ref,"ordinal":index + 1}}),
                ),
            ));
        }
        let entry = encode(index);
        if !(picked.is_empty() || bytes + entry.len() < cap) {
            break;
        }
        bytes += entry.len() + 1;
        picked.push((index, entry));
    }
    if start.is_none() {
        picked.reverse();
    }
    let next = picked
        .last()
        .map(|(index, _)| index + 1)
        .or(start)
        .filter(|next| *next < count);
    let mut page = format!(
        "{{\"history_version\":{},\"incarnation\":{},\"messages\":[{}]",
        session.history_version,
        json!(session.incarnation()),
        picked
            .iter()
            .map(|(_, e)| e.as_str())
            .collect::<Vec<_>>()
            .join(",")
    );
    if let Some(next) = next {
        page.push_str(&format!(",\"next_from_ordinal\":{}", next + 1));
    }
    if let Some(head) = head {
        page.push_str(&format!(",\"head\":{}", Value::Object(head.to_head())));
    }
    page.push('}');
    let framed = page.len() as u64 + FRAME_HEADER;
    if framed > FRAME_LIMIT {
        let ordinal = picked.first().map_or(1, |(i, _)| *i as u64 + 1);
        return Err(Refusal::new(
            errors::REPLY_TOO_LARGE,
            "the message does not fit one transport frame",
            Some(
                json!({"bytes": framed, "limit": FRAME_LIMIT, "subject": {"kind": "message", "session": session_ref, "ordinal": ordinal}}),
            ),
        ));
    }
    Ok(page)
}

/// The wake directive the full reader parsed from the run's newest assistant row.
fn full_directives(
    run: &RunRecord,
    rows: &[Row],
    attribution: &[Option<String>],
) -> Option<Vec<cortexkit_role_llm_runner::directives::Directive>> {
    use cortexkit_role_llm_runner::directives::{parse_trailing, Directive, DirectiveName};
    if run.state != "completed" || !run.directives.contains(&DirectiveName::Wake) {
        return None;
    }
    let row = rows
        .iter()
        .zip(attribution)
        .rev()
        .find(|(row, owner)| {
            owner.as_deref() == Some(&run.run_id) && row.role == "assistant" && row.error.is_none()
        })?
        .0;
    let text = cortexkit_role_llm_runner::run::join_text_parts(&row.text);
    parse_trailing(&text).map(|wake| vec![Directive::from(wake)])
}

/// `run.status` as the full-history reader answered it, after observation.
fn full_status(f: &Fixture, run_id: &str) -> Value {
    let session_ref = key();
    let session = current(f);
    let Some(run) = f
        .runner
        .store
        .read(&session_ref, |tx| tx.run::<RunRecord>(run_id))
        .unwrap()
        .filter(|r| r.lineage == session.lineage && r.state != "retracted")
    else {
        return json!({"state": "unknown"});
    };
    let state = if run.state == "pending" {
        "active"
    } else {
        run.state.as_str()
    };
    let mut status = RunStatus::new(state);
    status.context_ceiling = run.context_ceiling.clone();
    if let Some(reason) = &run.reason {
        status = status.with_reason(RunReason::from(reason.clone()));
    }
    if let Some(error) = run
        .error
        .clone()
        .and_then(|e| serde_json::from_value(e).ok())
    {
        status = status.with_error(error);
    }
    if run.terminal() {
        let sends: Vec<SendRecord> = f.runner.store.read(&session_ref, |tx| tx.sends()).unwrap();
        let undelivered = run
            .steers
            .iter()
            .filter(|id| {
                !sends.iter().any(|s| {
                    &&s.send_id == id && s.delivered.as_ref().is_some_and(|d| d.is_delivered())
                })
            })
            .cloned()
            .collect();
        status = status.with_undelivered_steers(undelivered);
    }
    let (rows, _) = full_rows(f, &session);
    let attribution = full_attribution(f, &session, &rows);
    status = status.with_usage(super::super::usage::run_usage(
        &rows,
        &attribution,
        &run.run_id,
    ));
    status.directives = full_directives(&run, &rows, &attribution);
    if run.terminal() {
        if let Some(finish) = full_finish(&run, &rows, &attribution) {
            status = status.with_finish(finish);
        }
    }
    let mut value = serde_json::to_value(status).unwrap();
    if run.terminal() {
        if let Some(last) = rows
            .iter()
            .zip(&attribution)
            .rev()
            .find(|(r, a)| a.as_deref() == Some(&run.run_id) && r.role == "assistant")
        {
            if let Some(finish) = &last.0.finish {
                value["final_step_finish_reason"] = json!(finish);
            }
        }
    }
    value
}

/// The normalized finish of the run's newest assistant row, from the AI SDK reason
/// OpenCode stores on it.
fn full_finish(
    run: &RunRecord,
    rows: &[Row],
    attribution: &[Option<String>],
) -> Option<cortexkit_role_llm_runner::finish::Finish> {
    let (last, _) = rows
        .iter()
        .zip(attribution)
        .rev()
        .find(|(r, a)| a.as_deref() == Some(&run.run_id) && r.role == "assistant")?;
    cortexkit_role_llm_runner::finish::normalize("ai-sdk", last.finish.as_deref(), false).unwrap()
}

/// `run.result` as the full-history reader answered it, after observation.
fn full_result(f: &Fixture, run_id: &str) -> Value {
    let session_ref = key();
    let session = current(f);
    let run = f
        .runner
        .store
        .read(&session_ref, |tx| tx.run::<RunRecord>(run_id))
        .unwrap()
        .filter(|r| r.lineage == session.lineage && r.state != "retracted")
        .expect("a known run");
    let state = if run.state == "pending" {
        "active"
    } else {
        run.state.as_str()
    };
    let mut result = RunResult::new(&run.run_id, state);
    result.context_ceiling = run.context_ceiling.clone();
    if let Some(reason) = &run.reason {
        result = result.with_reason(reason);
    }
    if let Some(error) = run
        .error
        .clone()
        .and_then(|e| serde_json::from_value(e).ok())
    {
        result = result.with_error(error);
    }
    let (rows, _) = full_rows(f, &session);
    let attribution = full_attribution(f, &session, &rows);
    result = result.with_usage(super::super::usage::run_usage(
        &rows,
        &attribution,
        &run.run_id,
    ));
    result.directives = full_directives(&run, &rows, &attribution);
    if run.terminal() {
        if let Some(finish) = full_finish(&run, &rows, &attribution) {
            result = result.with_finish(finish);
        }
    }
    if run.state == "completed" {
        let index = rows
            .iter()
            .zip(&attribution)
            .rposition(|(r, a)| {
                a.as_deref() == Some(&run.run_id) && r.role == "assistant" && r.error.is_none()
            })
            .or_else(|| {
                attribution
                    .iter()
                    .rposition(|a| a.as_deref() == Some(&run.run_id))
            });
        if let Some(index) = index {
            let row = &rows[index];
            let text = if row.role == "assistant" {
                cortexkit_role_llm_runner::run::join_text_parts(&row.text)
            } else {
                String::new()
            };
            result = result.with_final_message(FinalMessage {
                ordinal: index as u64 + 1,
                mid: row.id.clone(),
                text,
            });
        }
    }
    serde_json::to_value(result).unwrap()
}

/// `future` run to its end at once: the fixture's host keeps its bodies in memory, so a
/// read the runner awaits never waits on it.
fn done<T>(future: impl std::future::Future<Output = T>) -> T {
    futures_util::FutureExt::now_or_never(Box::pin(future))
        .expect("a read of bodies the fixture holds finishes at once")
}

fn page(f: &Fixture, mode: ReadMode<'_>, limit: usize, cap: usize) -> Result<String, Refusal> {
    // Compare stored rows here; default marker rendering has separate coverage.
    done(f.runner.page(
        &key(),
        &current(f),
        mode,
        limit,
        cap,
        cortexkit_role_llm_runner::read::MediaMode::Blocks,
        super::read::ReadOptions::default(),
    ))
}

fn status(f: &Fixture, run_id: &str) -> Value {
    let session = current(f);
    match f
        .runner
        .store
        .read(&key(), |tx| tx.run_summary::<RunMeta>(run_id))
        .unwrap()
        .filter(|r| r.lineage == session.lineage && r.state != "retracted")
    {
        Some(run) => done(f.runner.run_status_of(&key(), &session, &run)).unwrap(),
        None => json!({"state": "unknown"}),
    }
}

fn result(f: &Fixture, run_id: &str) -> Value {
    let session = current(f);
    let run = f
        .runner
        .store
        .read(&key(), |tx| tx.run_summary::<RunMeta>(run_id))
        .unwrap()
        .unwrap();
    done(f.runner.run_result_of(&key(), &session, &run)).unwrap()
}

fn same(new: Result<String, Refusal>, old: Result<String, Refusal>, what: &str) {
    match (new, old) {
        (Ok(new), Ok(old)) => assert_eq!(new, old, "{what}: page differs"),
        (Err(new), Err(old)) => {
            assert_eq!(new.code, old.code, "{what}");
            assert_eq!(new.detail, old.detail, "{what}");
        }
        (new, old) => panic!(
            "{what}: new {:?} but full reader {:?}",
            new.map(|_| ()).map_err(|e| e.code),
            old.map(|_| ()).map_err(|e| e.code)
        ),
    }
}

/// Observe, then compare every page shape, and every run's status and result, with the
/// full-history readers.
async fn assert_parity(f: &Fixture, what: &str) {
    f.observe(&key()).await;
    let session = current(f);
    let (rows, _) = full_rows(f, &session);
    assert!(!rows.is_empty(), "{what}: nothing to compare");
    let lineage = session.lineage.clone();
    let mut modes = vec![ReadMode::Tail, ReadMode::Range { from_ordinal: 0 }];
    for at in [0, rows.len() / 2, rows.len().saturating_sub(1)] {
        modes.push(ReadMode::Range {
            from_ordinal: at as u64,
        });
        modes.push(ReadMode::After {
            mid: &rows[at].id,
            history_version: current(f).history_version,
        });
    }
    modes.push(ReadMode::Range {
        from_ordinal: rows.len() as u64 + 3,
    });
    modes.push(ReadMode::After {
        mid: "no-such-message",
        history_version: current(f).history_version,
    });
    for mode in modes {
        for (limit, cap) in [
            (50, MAX_BYTES_DEFAULT as usize),
            (1, MAX_BYTES_DEFAULT as usize),
            (3, 1),
            (500, 2_000),
        ] {
            same(
                page(f, mode.clone(), limit, cap),
                full_page(f, mode.clone(), limit, cap),
                &format!("{what}: {mode:?} limit {limit} cap {cap}"),
            );
        }
    }
    let runs: Vec<RunRecord> = f.runner.store.read(&key(), |tx| tx.runs()).unwrap();
    assert!(!runs.is_empty(), "{what}: no run to compare");
    for run in runs
        .iter()
        .filter(|r| r.lineage == lineage && r.state != "retracted")
    {
        assert_eq!(
            status(f, &run.run_id),
            full_status(f, &run.run_id),
            "{what}: status of {}",
            run.run_id
        );
        assert_eq!(
            result(f, &run.run_id),
            full_result(f, &run.run_id),
            "{what}: result of {}",
            run.run_id
        );
        assert_eq!(
            status(f, &run.run_id)["usage"],
            result(f, &run.run_id)["usage"],
            "{what}: status and result usage differ"
        );
    }
}

fn assistant(
    id: &str,
    parent: Option<&str>,
    finish: &str,
    tokens: Option<Value>,
    model: (&str, &str, Option<&str>),
    text: &str,
) -> String {
    let mut info = json!({"id": id, "role": "assistant", "finish": finish, "providerID": model.0, "modelID": model.1, "time": {"created": 30, "completed": 31}});
    if let Some(parent) = parent {
        info["parentID"] = json!(parent);
    }
    if let Some(tokens) = tokens {
        info["tokens"] = tokens;
    }
    if let Some(variant) = model.2 {
        info["variant"] = json!(variant);
    }
    json!({"info": info, "parts": [{"id": format!("{id}-text"), "type": "text", "text": text}]})
        .to_string()
}

fn personal(id: &str) -> String {
    json!({"info": {"id": id, "role": "user", "time": {"created": 40}}, "parts": [{"id": format!("{id}-text"), "type": "text", "text": "a person's own turn"}]}).to_string()
}

fn tokens(input: u64, output: u64, reasoning: u64, read: u64, write: u64) -> Value {
    json!({"input": input, "output": output, "reasoning": reasoning, "cache": {"read": read, "write": write}})
}

/// The run each served entry names, by message id.
fn attribution_by_mid(f: &Fixture) -> BTreeMap<String, Option<String>> {
    let page: Value = serde_json::from_str(
        &page(
            f,
            ReadMode::Range { from_ordinal: 0 },
            500,
            MAX_BYTES_DEFAULT as usize,
        )
        .unwrap(),
    )
    .unwrap();
    page["messages"]
        .as_array()
        .unwrap()
        .iter()
        .map(|m| {
            (
                m["mid"].as_str().unwrap().to_owned(),
                m["run"]["run_id"].as_str().map(str::to_owned),
            )
        })
        .collect()
}

#[tokio::test]
async fn many_sends_parentless_and_personal_rows_match_the_full_readers() {
    let f = fixture();
    let mut first = send("hello", "first");
    first["directives"] = json!(["wake"]);
    let first = f.call(&owner(), "session.send", first).await.unwrap();
    let host = f.host.only();
    // An ordered send steered into the running turn reports its delivery on its row.
    f.call(
        &owner(),
        "session.send",
        json!({"send_id": "steered", "prompt": "also this", "delivery": ["steer", "idle_start"]}),
    )
    .await
    .unwrap();
    f.host
        .answer(&host, "first answer <wake in=\"90s\"/>", None);
    let second = f
        .call(&owner(), "session.send", send("again", "second"))
        .await
        .unwrap();
    // A parentless assistant step belongs to the turn of the latest user row.
    f.host.push_raw(&assistant(
        "parentless-1",
        None,
        "tool-calls",
        Some(tokens(5, 6, 1, 0, 0)),
        ("openai", "gpt-5", Some("high")),
        "thinking",
    ));
    f.host.answer(&host, "second answer", None);
    // A person's own turn, its answer, and a parentless answer after it belong to no run.
    f.host.push_raw(&personal("personal-1"));
    f.host.push_raw(&assistant(
        "personal-answer",
        Some("personal-1"),
        "stop",
        Some(tokens(9, 9, 0, 0, 0)),
        ("openai", "gpt-5", None),
        "mine",
    ));
    f.host.push_raw(&assistant(
        "parentless-2",
        None,
        "stop",
        Some(tokens(3, 3, 0, 0, 0)),
        ("openai", "gpt-5", None),
        "also mine",
    ));
    let third = f
        .call(&owner(), "session.send", send("third", "third"))
        .await
        .unwrap();
    f.host.answer(&host, "third answer", Some("call-1"));
    assert_parity(&f, "many sends").await;
    let runs = attribution_by_mid(&f);
    assert_eq!(runs["parentless-1"].as_deref(), second["run_id"].as_str());
    for unowned in ["personal-1", "personal-answer", "parentless-2"] {
        assert_eq!(runs[unowned], None, "{unowned} must belong to no run");
    }
    assert_eq!(
        runs.values()
            .filter(|r| r.as_deref() == third["run_id"].as_str())
            .count(),
        2
    );
    let first_run = first["run_id"].as_str().unwrap();
    assert_eq!(
        runs.values()
            .filter(|r| r.as_deref() == Some(first_run))
            .count(),
        3,
        "first turn, steer and answer"
    );
    assert_eq!(
        result(&f, first_run)["directives"],
        json!([{"name": "wake", "in_ms": 90000}])
    );
    let page: Value = serde_json::from_str(
        &page(
            &f,
            ReadMode::Range { from_ordinal: 0 },
            500,
            MAX_BYTES_DEFAULT as usize,
        )
        .unwrap(),
    )
    .unwrap();
    assert_eq!(
        page["messages"][1]["delivered_as"],
        json!({"mode": "steer"}),
        "{}",
        page["messages"][1]
    );
}

/// `session.head` carries the session's spend (every finished step its runs own, counted
/// once as it is stored, across runs, `since` naming the first counted run), the model
/// the newest user message names, and the caller's own send grant.
#[tokio::test]
async fn session_head_carries_spend_model_and_the_callers_grant() {
    let f = fixture();
    let first = f
        .call(&owner(), "session.send", send("hello", "first"))
        .await
        .unwrap();
    let first = first["run_id"].as_str().unwrap().to_owned();
    let parent = |f: &Fixture, index: usize| {
        f.host.session(|s| {
            serde_json::from_str::<Value>(&s.rows[index]).unwrap()["info"]["id"]
                .as_str()
                .unwrap()
                .to_owned()
        })
    };
    let opus = ("anthropic", "claude-opus-5", None);
    let first_parent = parent(&f, 0);
    let one = assistant(
        "one",
        Some(&first_parent),
        "tool-calls",
        Some(tokens(3, 4, 0, 10, 2)),
        opus,
        "a",
    );
    f.host.push_raw(&one);
    f.host.push_raw(&assistant(
        "two",
        Some(&first_parent),
        "stop",
        Some(tokens(1, 2, 0, 0, 0)),
        opus,
        "done",
    ));
    let id = f.host.only();
    f.host.sessions.lock().unwrap().get_mut(&id).unwrap().busy = false;
    assert_parity(&f, "first run").await;
    let head = f.call(&owner(), "session.head", json!({})).await.unwrap();
    assert_eq!(head["usage"]["since"], first, "{head}");
    assert_eq!(head["usage"]["steps"], 2, "{head}");
    assert_eq!(head["usage"]["input_tokens"], 4, "{head}");
    assert_eq!(head["usage"]["cached_input_tokens"], 10, "{head}");
    assert_eq!(head["usage"]["output_tokens"], 6, "{head}");
    assert_eq!(
        head["model"],
        json!({"provider": "anthropic", "model": "claude-opus-5"})
    );
    assert_eq!(
        head["sender"],
        json!({"modes": ["tool_result", "steer", "idle_start"], "interrupt": true, "owner": true})
    );
    // Reading again counts nothing twice, and neither does storing the same step
    // again, as a lineage that keeps it after a cut does.
    assert_eq!(
        f.call(&owner(), "session.head", json!({})).await.unwrap()["usage"],
        head["usage"]
    );
    f.runner
        .store
        .write(&owner().session_ref().unwrap(), |tx| {
            tx.count_step("one", &first, &one)
        })
        .unwrap();
    assert_eq!(
        f.call(&owner(), "session.head", json!({})).await.unwrap()["usage"],
        head["usage"]
    );
    // A second run's step adds to the same totals; `since` stays the first run.
    f.call(&owner(), "session.send", send("again", "second"))
        .await
        .unwrap();
    let second_parent = parent(&f, 3);
    f.host.push_raw(&assistant(
        "three",
        Some(&second_parent),
        "stop",
        Some(tokens(5, 1, 0, 0, 0)),
        opus,
        "again",
    ));
    f.host.sessions.lock().unwrap().get_mut(&id).unwrap().busy = false;
    assert_parity(&f, "second run").await;
    let head = f.call(&owner(), "session.head", json!({})).await.unwrap();
    assert_eq!(head["usage"]["since"], first, "{head}");
    assert_eq!(head["usage"]["steps"], 3, "{head}");
    assert_eq!(head["usage"]["input_tokens"], 9, "{head}");
    assert_eq!(head["usage"]["output_tokens"], 7, "{head}");
}

/// `session.head` reads its last run from the newest stored runs alone: with twenty
/// times the finished runs and the same messages it decodes no more run records, and
/// at most a few. A head that read every run the session ever had would grow with the
/// session's run history.
#[tokio::test]
async fn session_head_decodes_only_the_newest_runs() {
    async fn head_with(earlier: usize) -> u64 {
        let f = fixture();
        let first = f
            .call(&owner(), "session.send", send("hello", "first"))
            .await
            .unwrap();
        let first = first["run_id"].as_str().unwrap().to_owned();
        let parent = f.host.session(|s| {
            serde_json::from_str::<Value>(&s.rows[0]).unwrap()["info"]["id"]
                .as_str()
                .unwrap()
                .to_owned()
        });
        f.host.push_raw(&assistant(
            "one",
            Some(&parent),
            "stop",
            Some(tokens(1, 1, 0, 0, 0)),
            ("anthropic", "claude-opus-5", None),
            "done",
        ));
        let id = f.host.only();
        f.host.sessions.lock().unwrap().get_mut(&id).unwrap().busy = false;
        f.observe(&key()).await;
        // Finished runs stored without a message of their own: the session's run
        // history grows while its messages stay the same. The newest is the last run.
        let newest = f
            .runner
            .store
            .write(&key(), |tx| {
                let mut run: RunRecord = tx.run(&first)?.unwrap();
                assert_eq!(run.state, "completed");
                for index in 0..earlier {
                    run.run_id = format!("finished-{index}");
                    tx.put_run(&run.run_id, &run)?;
                }
                Ok(run.run_id)
            })
            .unwrap();
        store::records::take_cost();
        let head = f.call(&owner(), "session.head", json!({})).await.unwrap();
        let decoded = store::records::take_cost().decoded[1];
        assert_eq!(head["last_run_state"]["run_id"], newest, "{head}");
        assert_eq!(head["last_run_state"]["state"], "completed", "{head}");
        decoded
    }
    let few = head_with(2).await;
    let many = head_with(40).await;
    assert_eq!(
        few, many,
        "session.head decoded the session's earlier runs: {few} run records with 2 of them, {many} with 40"
    );
    assert!(many <= 2, "session.head decoded {many} run records");
}

/// The newest run is found by walking the session's runs in `seq` order from the newest,
/// never by reading all of them and sorting.
#[test]
fn the_newest_run_is_read_in_run_order() {
    let f = fixture();
    let plan: Vec<String> = f
        .store
        .with_read(|conn| {
            let mut statement = conn.prepare(&format!(
                "EXPLAIN QUERY PLAN {}",
                store::records::NEWEST_RUN_SUMMARY
            ))?;
            let rows = statement.query_map(rusqlite::params!["s", "l", 9], |row| {
                row.get::<_, String>(3)
            })?;
            rows.collect()
        })
        .unwrap();
    let plan = plan.join(" | ");
    assert!(
        plan.contains("USING INDEX harness_runner_run_order (session_ref=? AND seq<?)"),
        "{plan}"
    );
    assert!(!plan.contains("TEMP B-TREE"), "{plan}");
}

#[tokio::test]
async fn usage_zero_absent_and_by_model_agree_on_status_and_result() {
    let f = fixture();
    let run = f
        .call(&owner(), "session.send", send("hello", "first"))
        .await
        .unwrap();
    let run = run["run_id"].as_str().unwrap().to_owned();
    let parent = f.host.session(|s| {
        serde_json::from_str::<Value>(&s.rows[0]).unwrap()["info"]["id"]
            .as_str()
            .unwrap()
            .to_owned()
    });
    let opus = ("anthropic", "claude-opus-5", None);
    let gpt = ("openai", "gpt-5", Some("high"));
    f.host.push_raw(&assistant(
        "zero",
        Some(&parent),
        "tool-calls",
        Some(tokens(0, 0, 0, 0, 0)),
        opus,
        "a",
    ));
    f.host.push_raw(&assistant(
        "absent",
        Some(&parent),
        "tool-calls",
        None,
        gpt,
        "b",
    ));
    f.host.push_raw(&assistant(
        "counted",
        Some(&parent),
        "tool-calls",
        Some(tokens(10, 20, 4, 100, 5)),
        gpt,
        "c",
    ));
    f.host.push_raw(&assistant(
        "last",
        Some(&parent),
        "stop",
        Some(tokens(1, 2, 0, 0, 7)),
        opus,
        "done",
    ));
    let id = f.host.only();
    f.host.sessions.lock().unwrap().get_mut(&id).unwrap().busy = false;
    assert_parity(&f, "usage").await;
    let expected = json!({"steps": 4, "unreported_steps": 2, "input_tokens": 11, "cached_input_tokens": 100, "cache_write_tokens": 12, "output_tokens": 26, "reasoning_tokens": 4,
        "by_model": [
            {"provider": "anthropic", "model": "claude-opus-5", "steps": 2, "unreported_steps": 1, "input_tokens": 1, "cache_write_tokens": 7, "output_tokens": 2},
            {"provider": "openai", "model": "gpt-5", "variant": "high", "steps": 2, "unreported_steps": 1, "input_tokens": 10, "cached_input_tokens": 100, "cache_write_tokens": 5, "output_tokens": 24, "reasoning_tokens": 4}]});
    assert_eq!(status(&f, &run)["usage"], expected);
    assert_eq!(result(&f, &run)["usage"], expected);
    assert_eq!(status(&f, &run)["final_step_finish_reason"], "stop");
    assert_eq!(result(&f, &run)["final_message"]["mid"], "last");
    // The normalized reason is the last model step's, never an earlier tool step's.
    assert_eq!(status(&f, &run)["finish"], "stop");
    assert_eq!(result(&f, &run)["finish"], "stop");
    // A run with no finished step yet reports zero steps and no totals.
    let quiet = f
        .call(&owner(), "session.send", send("quiet", "quiet"))
        .await
        .unwrap();
    assert_parity(&f, "no steps").await;
    let quiet = quiet["run_id"].as_str().unwrap();
    assert_eq!(
        status(&f, quiet)["usage"],
        json!({"steps": 0, "unreported_steps": 0, "by_model": []})
    );
    // A run that hasn't ended carries no finish, and nor does a run without a step.
    assert!(status(&f, quiet).get("finish").is_none());
    assert!(result(&f, quiet).get("finish").is_none());
}

/// The last step's AI SDK reason maps through the contract's table: a step cut at its
/// output cap reports `length`, a filtered one `content_filter` (llm-runner §6.6). A
/// step OpenCode records as `unknown` never ends the run, since OpenCode keeps looping.
#[tokio::test]
async fn an_ended_runs_finish_is_the_last_steps_normalized_reason() {
    let opus = ("anthropic", "claude-opus-5", None);
    for (raw, expected) in [("length", "length"), ("content-filter", "content_filter")] {
        let f = fixture();
        let run = f
            .call(&owner(), "session.send", send("hello", "first"))
            .await
            .unwrap();
        let run = run["run_id"].as_str().unwrap().to_owned();
        let parent = f.host.session(|s| {
            serde_json::from_str::<Value>(&s.rows[0]).unwrap()["info"]["id"]
                .as_str()
                .unwrap()
                .to_owned()
        });
        f.host.push_raw(&assistant(
            "tool-step",
            Some(&parent),
            "tool-calls",
            Some(tokens(1, 1, 0, 0, 0)),
            opus,
            "a",
        ));
        f.host.push_raw(&assistant(
            "last",
            Some(&parent),
            raw,
            Some(tokens(1, 1, 0, 0, 0)),
            opus,
            "cut",
        ));
        let id = f.host.only();
        f.host.sessions.lock().unwrap().get_mut(&id).unwrap().busy = false;
        assert_parity(&f, raw).await;
        let status = status(&f, &run);
        assert_eq!(status["state"], "completed", "{raw}: {status}");
        assert_eq!(status["finish"], expected, "{raw}: {status}");
        let result = result(&f, &run);
        assert_eq!(result["finish"], expected, "{raw}: {result}");
    }
}

#[tokio::test]
async fn a_late_receipt_moves_stored_entries_and_rebuilds_only_their_run() {
    let f = fixture();
    let first = f
        .call(&owner(), "session.send", send("hello", "first"))
        .await
        .unwrap();
    let host = f.host.only();
    f.host.answer(&host, "first answer", None);
    f.observe(&key()).await;
    // The host turns busy before the next send reaches it: the queued send waits in the
    // ledger with no message id yet.
    f.host.sessions.lock().unwrap().get_mut(&host).unwrap().busy = true;
    let second = f
        .call(
            &owner(),
            "session.send",
            json!({"prompt": "queued", "send_id": "second", "delivery": "queue"}),
        )
        .await
        .unwrap();
    // The host writes the queued prompt, and an answer to it, before the receipt says so.
    f.host.push_raw(&personal("late-user"));
    f.host.push_raw(&assistant(
        "late-answer",
        Some("late-user"),
        "stop",
        Some(tokens(4, 4, 0, 0, 0)),
        ("openai", "gpt-5", None),
        "late",
    ));
    f.observe(&key()).await;
    assert_eq!(attribution_by_mid(&f)["late-user"], None);
    assert_eq!(second["state"], "pending", "{second}");
    let delivery: SendRecord = f
        .runner
        .store
        .read(&key(), |tx| tx.sends::<SendRecord>())
        .unwrap()
        .pop()
        .expect("the queued send is the newest send record");
    let second_run = delivery.run_id.as_str();
    let receipt = f
        .ledger
        .lock()
        .unwrap()
        .record(&DeliveryId(delivery.delivery_id.clone()))
        .unwrap();
    assert!(
        receipt.as_ref().is_some_and(|r| r.host_metadata.is_none()),
        "the queued send must wait without a message id: {receipt:?}"
    );
    assert_eq!(status(&f, second_run)["usage"]["steps"], 0);
    f.ledger
        .lock()
        .unwrap()
        .bind_host_metadata(
            &DeliveryId(delivery.delivery_id.clone()),
            thalamus_harness::ledger::HostDeliveryMetadata {
                encoding: "fake".into(),
                message_id: thalamus_harness::contract::MessageId("late-user".into()),
                part_id: "late-user-text".into(),
            },
        )
        .unwrap();
    take_visits();
    f.observe(&key()).await;
    let visits = take_visits();
    assert_eq!(
        visits.written_rows, 0,
        "a late receipt rewrote entry bodies: {visits:?}"
    );
    assert_eq!(
        visits.projection_writes, 1,
        "only the run that gained entries is rebuilt: {visits:?}"
    );
    let runs = attribution_by_mid(&f);
    assert_eq!(runs["late-user"].as_deref(), Some(second_run));
    assert_eq!(runs["late-answer"].as_deref(), Some(second_run));
    assert_eq!(status(&f, second_run)["usage"]["steps"], 1);
    assert_eq!(
        status(&f, first["run_id"].as_str().unwrap())["usage"]["steps"],
        1
    );
    assert_parity(&f, "late receipt").await;
}

#[tokio::test]
async fn lineage_change_byte_cap_and_frame_refusals_match_the_full_readers() {
    let f = fixture();
    let first = f
        .call(&owner(), "session.send", send("hello", "first"))
        .await
        .unwrap();
    let host = f.host.only();
    f.host.answer(&host, "first answer", None);
    let before = f.call(&owner(), "session.read", json!({})).await.unwrap();
    let old = current(&f).lineage;
    // An edit of an earlier host row moves the session to a new lineage.
    {
        let mut hosts = f.host.sessions.lock().unwrap();
        let rows = &mut hosts.get_mut(&host).unwrap().rows;
        let mut row: Value = serde_json::from_str(&rows[1]).unwrap();
        row["parts"][0]["text"] = json!("edited answer");
        rows[1] = row.to_string();
    }
    let image = json!({"info":{"id":"large-image","role":"user","time":{"created":2}},"parts":[{"id":"image","type":"file","mime":"image/png","url":format!("data:image/png;base64,{}","a".repeat(5*1024*1024))}]});
    f.host.push_raw(&image.to_string());
    f.host.push_raw(&assistant(
        "after-image",
        Some("large-image"),
        "stop",
        None,
        ("openai", "gpt-5", None),
        "small",
    ));
    assert_parity(&f, "new lineage").await;
    // A cursor read under the earlier history version is refused once history changed.
    let refused = f
        .call(
            &owner(),
            "session.read",
            json!({"after_mid": before["messages"][0]["mid"],
                "history_version": before["history_version"]}),
        )
        .await
        .unwrap_err();
    assert_eq!(refused.code, errors::HISTORY_CHANGED);
    let session = current(&f);
    assert_ne!(session.lineage, old);
    // The image alone cannot fit a frame: refused by name, never cut.
    let refused = page(
        &f,
        ReadMode::Range { from_ordinal: 3 },
        5,
        MAX_BYTES_DEFAULT as usize,
    )
    .unwrap_err();
    assert_eq!(refused.code, errors::REPLY_TOO_LARGE);
    assert_eq!(
        refused.detail.unwrap()["subject"],
        json!({"kind": "message", "session": key(), "ordinal": 3})
    );
    // A page stops before it, and a byte cap stops a page after its first entry.
    let served: Value = serde_json::from_str(
        &page(
            &f,
            ReadMode::Range { from_ordinal: 0 },
            5,
            MAX_BYTES_DEFAULT as usize,
        )
        .unwrap(),
    )
    .unwrap();
    assert_eq!(served["messages"].as_array().unwrap().len(), 2);
    assert_eq!(served["next_from_ordinal"], 3);
    let capped: Value =
        serde_json::from_str(&page(&f, ReadMode::Range { from_ordinal: 0 }, 5, 1).unwrap())
            .unwrap();
    assert_eq!(capped["messages"].as_array().unwrap().len(), 1);
    assert_eq!(capped["messages"][1], Value::Null);
    assert_eq!(
        status(&f, first["run_id"].as_str().unwrap()),
        full_status(&f, first["run_id"].as_str().unwrap())
    );
}

/// A sentinel's text: large, and never part of what the checked operation serves.
const SENTINEL: usize = 600_000;

/// Store parentless assistant steps through ordinal `count`, each named after its
/// ordinal and owned by `run_id` exactly as observation would attribute them, and give
/// the host the same rows. Entries at the ordinals in `sentinels` carry a large text.
fn seed(f: &Fixture, count: usize, run_id: &str, sentinels: &[usize]) -> Vec<String> {
    let session = current(f);
    let mut rows = Vec::new();
    f.runner
        .store
        .write(&key(), |tx| {
            let start = tx.entry_catalog(&session.lineage)?.end as usize;
            for ordinal in start..=count {
                let mid = format!("seed-{ordinal}");
                let size = if sentinels.contains(&ordinal) { SENTINEL } else { 400 + ordinal % 5 * 50 };
                let raw = json!({"info":{"id":mid,"role":"assistant","time":{"created":ordinal,"completed":ordinal},"finish":"stop","providerID":"anthropic","modelID":"claude-opus-5","tokens":{"input":ordinal % 3,"output":2,"reasoning":0,"cache":{"read":0,"write":0}}},"parts":[{"id":format!("part-{ordinal}"),"type":"text","text":"y".repeat(size)}]}).to_string();
                tx.append_entries(
                    &session.lineage,
                    &[EntryInput {
                        mid: &mid, raw: &raw, written_at: ordinal as u64, role: "assistant", parent_mid: None,
                        origin: "host", host_semantic_digest: "seed", entry_digest: "seed", run_id: Some(run_id),
                        delivered_as: None, anchor_mid: None, tag_rendered: false,
                    }],
                    SourceCheckpoint::default(),
                )?;
                f.host.push_raw(&raw);
                rows.push(raw);
            }
            Ok(())
        })
        .unwrap();
    rows
}

/// The entry bodies read since the last call, and their ordinals in read order.
fn taken() -> (super::super::store::entries::Visits, Vec<u64>) {
    let visited = take_visited();
    (take_visits(), visited)
}

fn mids(page: &str) -> Vec<String> {
    let page: Value = serde_json::from_str(page).unwrap();
    page["messages"]
        .as_array()
        .unwrap()
        .iter()
        .map(|m| m["mid"].as_str().unwrap().to_owned())
        .collect()
}

/// A finished first turn followed by 1,000 seeded steps of the same run.
async fn seeded(sentinels: &[usize]) -> (Fixture, String) {
    let f = fixture();
    let first = f
        .call(&owner(), "session.send", send("hello", "first"))
        .await
        .unwrap();
    f.host.answer(&f.host.only(), "first answer", None);
    f.observe(&key()).await;
    let run = first["run_id"].as_str().unwrap().to_owned();
    seed(&f, 1_000, &run, sentinels);
    f.observe(&key()).await;
    (f, run)
}

#[tokio::test]
async fn session_read_page_visits_only_served_entries() {
    let (f, run) = seeded(&[2, 99, 151, 152, 299, 311, 949, 999]).await;
    take_visits();
    let range = page(&f, ReadMode::Range { from_ordinal: 100 }, 50, 4_000_000).unwrap();
    let (visits, visited) = taken();
    assert_eq!(
        mids(&range),
        (100..150).map(|n| format!("seed-{n}")).collect::<Vec<_>>()
    );
    let served: Value = serde_json::from_str(&range).unwrap();
    assert_eq!(served["next_from_ordinal"], 150);
    assert_eq!(
        served["messages"][0]["run"],
        json!({"run_id": run, "episode": "1", "final": false})
    );
    assert_eq!(
        visited,
        (100..150).collect::<Vec<_>>(),
        "session.read visited an unserved transcript entry"
    );
    assert_eq!(
        (
            visits.rebuild_rows,
            visits.written_rows,
            visits.projection_writes
        ),
        (0, 0, 0),
        "{visits:?}"
    );

    let tail = page(&f, ReadMode::Tail, 50, 4_000_000).unwrap();
    let (visits, visited) = taken();
    assert_eq!(mids(&tail).last().unwrap(), "seed-1000");
    let served: Value = serde_json::from_str(&tail).unwrap();
    assert_eq!(
        served["messages"][49]["run"]["final"], true,
        "the run's newest entry is its final one"
    );
    // The page's bodies are read in one batch, oldest first.
    assert_eq!(
        visited,
        (951..=1000).collect::<Vec<_>>(),
        "session.read visited an unserved transcript entry"
    );
    assert_eq!(visits.rebuild_rows, 0);

    // A byte cap stops the page after a few entries. The page reads in one batch the
    // bodies of the entries whose stored sizes fit the cap, and on its own the one entry
    // that tells it the next doesn't fit, and nothing after either.
    let capped = page(
        &f,
        ReadMode::After {
            mid: "seed-299",
            history_version: current(&f).history_version,
        },
        50,
        2_400,
    )
    .unwrap();
    let (visits, visited) = taken();
    let served = mids(&capped);
    assert!(!served.is_empty() && served.len() < 10, "{served:?}");
    assert_eq!(served[0], "seed-300");
    let session = current(&f);
    let sizes = f
        .runner
        .store
        .snapshot(&key(), |tx| {
            (300..350u64)
                .map(|ordinal| Ok(tx.entry_size(&session.lineage, ordinal)?.unwrap_or(0)))
                .collect::<rusqlite::Result<Vec<_>>>()
        })
        .unwrap();
    let (mut batch, mut total) = (0u64, 0usize);
    for size in sizes {
        if batch > 0 && total + size > 2_400 {
            break;
        }
        total += size;
        batch += 1;
    }
    let end = batch.max(served.len() as u64 + 1);
    assert_eq!(
        visited,
        (300..300 + end).collect::<Vec<_>>(),
        "session.read visited an entry past the byte cap"
    );
    assert!(visits.body_bytes < SENTINEL, "{visits:?}");
}

#[tokio::test]
async fn run_summary_readers_visit_no_transcript_body() {
    let (f, run) = seeded(&[2, 500, 998]).await;
    take_visits();
    let status = status(&f, &run);
    let visits = take_visits();
    // The first turn's answer reported nothing; each seeded step reported `ordinal % 3`
    // input tokens (none at a multiple of three) and two output tokens.
    let input: u64 = (3..=1000u64).map(|n| n % 3).sum();
    assert_eq!(status["state"], "completed", "{status}");
    assert_eq!(status["usage"]["steps"], 999);
    assert_eq!(status["usage"]["unreported_steps"], 1);
    assert_eq!(status["usage"]["input_tokens"], input);
    assert_eq!(status["usage"]["output_tokens"], 998 * 2);
    assert_eq!(status["final_step_finish_reason"], "stop");
    assert_eq!(
        visits.body_rows, 0,
        "run.status read transcript bodies: {visits:?}"
    );
    assert_eq!(
        (
            visits.rebuild_rows,
            visits.written_rows,
            visits.projection_writes
        ),
        (0, 0, 0)
    );

    let result = result(&f, &run);
    let (visits, visited) = taken();
    assert_eq!(result["usage"], status["usage"]);
    assert_eq!(result["final_message"]["mid"], "seed-1000");
    assert_eq!(result["final_message"]["ordinal"], 1000);
    assert_eq!(
        visited,
        vec![1000],
        "run.result read more than its final message: {visits:?}"
    );
    assert_eq!((visits.rebuild_rows, visits.written_rows), (0, 0));

    // Through dispatch, status adds nothing to what the observation before it reads.
    f.observe(&key()).await;
    let observe = take_visits();
    let dispatched = f
        .call(&owner(), "run.status", json!({"run_id": run}))
        .await
        .unwrap();
    let visits = take_visits();
    assert_eq!(dispatched, status);
    assert_eq!(
        (visits.body_rows, visits.rebuild_rows, visits.written_rows),
        (observe.body_rows, observe.rebuild_rows, 0),
        "run.status read transcript bodies of its own"
    );
}

/// One tool part as OpenCode stores it: its result text once completed.
fn tool(call: &str, status: &str) -> Value {
    let mut state = json!({"status": status, "input": {"call": call}});
    if status == "completed" {
        state["output"] = json!(format!("result of {call}"));
    }
    json!({"id": format!("p-{call}"), "type": "tool", "callID": call, "tool": "read", "state": state})
}

fn set_row(f: &Fixture, mid: &str, row: Value) {
    let id = f.host.only();
    let mut sessions = f.host.sessions.lock().unwrap();
    let rows = &mut sessions.get_mut(&id).unwrap().rows;
    let at = rows
        .iter()
        .position(|r| serde_json::from_str::<Value>(r).unwrap()["info"]["id"] == mid)
        .unwrap();
    rows[at] = row.to_string();
}

/// The earlier carrier search: the newest assistant message of the whole history.
fn full_history_carrier(history: &[String]) -> Option<(String, u32, String)> {
    let message = history.iter().rev().find_map(|stored| {
        let value: Value = serde_json::from_str(stored).ok()?;
        (value["info"]["role"] == "assistant").then_some(value)
    })?;
    super::super::tool_result::carrier(&message)
}

/// The earlier edit remapping, over the whole history in memory.
fn full_history_remap(edits: Vec<Edit>, history: &[String]) -> Vec<Edit> {
    let order: Vec<(String, bool)> = history
        .iter()
        .map(|stored| {
            let value: Value = serde_json::from_str(stored).unwrap_or(Value::Null);
            let mid = value["info"]["id"].as_str().unwrap_or_default().to_owned();
            (mid, crate::compaction::opencode::delivered_send(&value))
        })
        .collect();
    let own: BTreeSet<&str> = order
        .iter()
        .filter(|(_, own)| *own)
        .map(|(mid, _)| mid.as_str())
        .collect();
    if own.is_empty() {
        return edits;
    }
    let position = |mid: &str| order.iter().position(|(m, _)| m == mid);
    let gap = |at: usize| -> Option<(String, InsertPosition)> {
        order[..at]
            .iter()
            .rev()
            .find(|(_, own)| !own)
            .map(|(m, _)| (m.clone(), InsertPosition::After))
            .or_else(|| {
                order[at..]
                    .iter()
                    .find(|(_, own)| !own)
                    .map(|(m, _)| (m.clone(), InsertPosition::Before))
            })
    };
    let mut out = Vec::new();
    for edit in edits {
        match edit {
            Edit::Insert {
                anchor_mid,
                messages,
                ..
            } if own.contains(anchor_mid.as_str()) => {
                if let Some((anchor_mid, position)) = position(&anchor_mid).and_then(gap) {
                    out.push(Edit::Insert {
                        anchor_mid,
                        position,
                        messages,
                    });
                }
            }
            Edit::Prepend { ref mid, .. }
            | Edit::Append { ref mid, .. }
            | Edit::ReplaceText { ref mid, .. }
            | Edit::RemovePart { ref mid, .. }
            | Edit::ReplacePart { ref mid, .. }
                if own.contains(mid.as_str()) => {}
            edit => out.push(edit),
        }
    }
    out
}

fn history(f: &Fixture) -> Vec<String> {
    full_rows(f, &current(f))
        .0
        .iter()
        .map(|r| r.raw.get().to_owned())
        .collect()
}

#[tokio::test]
async fn tool_result_landing_reads_only_carrier_and_new_entries() {
    let f = fixture();
    let first = f
        .call(&owner(), "session.send", send("hello", "first"))
        .await
        .unwrap();
    let run = first["run_id"].as_str().unwrap().to_owned();
    let parent = f
        .host
        .session(|s| serde_json::from_str::<Value>(&s.rows[0]).unwrap()["info"]["id"].clone());
    seed(&f, 400, &run, &[1, 2, 398, 399]);
    f.host.push_raw(&json!({"info": {"id": "a1", "role": "assistant", "parentID": parent, "time": {"created": 5}}, "parts": [{"id": "a1-text", "type": "text", "text": "checking"}, tool("c1", "running")]}).to_string());
    let reply = f
        .call(&owner(), "session.send", json!({"send_id": "rides", "prompt": "reminder rides", "delivery": ["tool_result", "steer", "idle_start"]}))
        .await
        .unwrap();
    assert_eq!(reply["state"], "pending", "{reply}");
    set_row(
        &f,
        "a1",
        json!({"info": {"id": "a1", "role": "assistant", "parentID": parent, "finish": "tool-calls", "time": {"created": 5, "completed": 6}}, "parts": [{"id": "a1-text", "type": "text", "text": "checking"}, tool("c1", "completed")]}),
    );
    f.host.push_raw(&json!({"info": {"id": "a2", "role": "assistant", "parentID": parent, "time": {"created": 7}}, "parts": []}).to_string());
    f.observe(&key()).await;
    let lineage = current(&f).lineage;
    let carrier_ordinal = f
        .runner
        .store
        .read(&key(), |tx| tx.entry_ordinal(&lineage, "a1"))
        .unwrap()
        .unwrap();
    assert_eq!(carrier_ordinal, 401);
    let newest = f
        .runner
        .store
        .snapshot(&key(), |tx| tx.newest_assistant(&lineage))
        .unwrap()
        .unwrap();
    assert_eq!(
        super::super::tool_result::carrier(&serde_json::from_str(&newest.raw).unwrap()),
        full_history_carrier(&history(&f))
    );
    take_visits();
    assert!(
        f.runner.land_tool_results(&key()).unwrap(),
        "the held send did not land"
    );
    let (visits, visited) = taken();
    let page: Value =
        serde_json::from_str(&page(&f, ReadMode::Tail, 1, 4_000_000).unwrap()).unwrap();
    let entry = &page["messages"][0];
    assert_eq!(entry["ordinal"], 402);
    assert_eq!(
        entry["delivered_as"],
        json!({"mode": "tool_result", "call_key": "p-c1"})
    );
    assert_eq!(entry["run"]["run_id"], json!(run));
    assert_eq!(entry["message"]["parts"][0]["text"], "reminder rides");
    take_visits();
    assert_eq!(
        visited,
        vec![carrier_ordinal],
        "tool-result landing read more than its carrier: {visits:?}"
    );
    assert_eq!(
        (
            visits.rebuild_rows,
            visits.written_rows,
            visits.projection_writes
        ),
        (0, 1, 1),
        "{visits:?}"
    );

    // The next steps replay the send through the engine's edits, remapped around the
    // send's own entry by index alone.
    set_row(
        &f,
        "a2",
        json!({"info": {"id": "a2", "role": "assistant", "parentID": parent, "finish": "stop", "time": {"created": 7, "completed": 8}}, "parts": [{"id": "a2-text", "type": "text", "text": "done"}]}),
    );
    f.observe(&key()).await;
    let own = entry["mid"].as_str().unwrap().to_owned();
    let own_ordinal = f
        .runner
        .store
        .snapshot(&key(), |tx| tx.entry_ordinal(&lineage, &own))
        .unwrap()
        .unwrap();
    let message =
        vec![json!({"info": {"role": "user"}, "parts": [{"type": "text", "text": "summary"}]})];
    let edits = vec![
        Edit::Insert {
            anchor_mid: own.clone(),
            position: InsertPosition::Before,
            messages: message.clone(),
        },
        Edit::Insert {
            anchor_mid: "a1".into(),
            position: InsertPosition::After,
            messages: message.clone(),
        },
        Edit::Drop {
            from: own_ordinal,
            to: own_ordinal + 1,
        },
        Edit::Drop {
            from: 3,
            to: own_ordinal + 1,
        },
        Edit::Drop {
            from: own_ordinal,
            to: 402,
        },
        Edit::Replace {
            from: own_ordinal,
            to: own_ordinal + 1,
            messages: message.clone(),
        },
        Edit::Replace {
            from: carrier_ordinal,
            to: 402,
            messages: message.clone(),
        },
        Edit::Prepend {
            mid: own.clone(),
            part: 0,
            text: "tag ".into(),
            field: Field::Text,
        },
        Edit::Append {
            mid: "a2".into(),
            part: 0,
            text: " more".into(),
            field: Field::Text,
        },
        Edit::RemovePart {
            mid: own.clone(),
            part: 0,
        },
    ];
    take_visits();
    let remapped = f
        .runner
        .store
        .snapshot(&key(), |tx| {
            super::super::tool_result::remap(edits.clone(), &lineage, tx)
        })
        .unwrap();
    let visits = take_visits();
    assert_eq!(remapped, full_history_remap(edits, &history(&f)));
    assert_eq!(
        remapped[0],
        Edit::Insert {
            anchor_mid: "a1".into(),
            position: InsertPosition::After,
            messages: message.clone()
        }
    );
    assert_eq!(
        remapped[3],
        Edit::Drop {
            from: 3,
            to: own_ordinal + 1
        }
    );
    assert_eq!(
        visits.body_rows, 0,
        "remapping read transcript bodies: {visits:?}"
    );
    take_visits();
    let replay = f
        .runner
        .tool_result_step(
            &key(),
            crate::runner::tool_result::Rendered {
                version: 1,
                edits: vec![],
            },
        )
        .await
        .unwrap()
        .expect("the landing kept the lineage");
    let visits = take_visits();
    assert_eq!(
        replay.edits,
        vec![Edit::Append {
            mid: "a1".into(),
            part: 1,
            text: "\n\nreminder rides".into(),
            field: Field::Output
        }]
    );
    assert_eq!(
        (visits.body_rows, visits.rebuild_rows, visits.written_rows),
        (0, 0, 0),
        "tool-result replay read transcript bodies: {visits:?}"
    );
    assert_eq!(full_history_carrier(&history(&f)), None);
    assert_parity(&f, "tool result").await;
}

#[tokio::test]
async fn step_limits_count_steps_from_the_run_summary() {
    let f = fixture();
    let mut params = send("hello", "first");
    params["stop_when"] = json!({"max_steps": 1000});
    let run = f.call(&owner(), "session.send", params).await.unwrap()["run_id"]
        .as_str()
        .unwrap()
        .to_owned();
    seed(&f, 999, &run, &[1, 2, 500, 997]);
    f.observe(&key()).await;
    take_visits();
    f.observe(&key()).await;
    let observe = take_visits();
    // 998 finished steps: the next one is not yet the last allowed.
    assert!(!f.step_limits(&key()).await.unwrap().final_step);
    let visits = take_visits();
    // The window state names the limits from the run summary: no more transcript
    // bodies than an observe reads, and nothing written.
    assert!(
        visits.body_rows <= observe.body_rows
            && visits.rebuild_rows <= observe.rebuild_rows
            && visits.written_rows == 0,
        "step limits read transcript bodies of their own: {visits:?} against {observe:?}"
    );
    seed(&f, 1000, &run, &[]);
    assert!(
        f.step_limits(&key()).await.unwrap().final_step,
        "the 1000th step must be the last allowed"
    );
}

#[tokio::test]
async fn the_run_summary_column_carries_no_tool_calls() {
    let f = fixture();
    let first = f
        .call(&owner(), "session.send", send("hello", "first"))
        .await
        .unwrap();
    f.host.answer(&f.host.only(), "answer", Some("call-1"));
    f.observe(&key()).await;
    let run_id = first["run_id"].as_str().unwrap();
    let (record, summary): (String, String) = f
        .store
        .with_conn(|c| {
            c.query_row(
                "SELECT record, summary FROM harness_runner_run WHERE run_id=?1",
                [run_id],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
        })
        .unwrap();
    let record: Value = serde_json::from_str(&record).unwrap();
    let summary: Value = serde_json::from_str(&summary).unwrap();
    assert_eq!(
        f.runner
            .store
            .snapshot(&key(), |tx| tx.run::<RunRecord>(run_id))
            .unwrap()
            .unwrap()
            .calls
            .len(),
        1,
        "the run made a call"
    );
    assert!(
        record.get("calls").is_none(),
        "hot run records must not decode the historical call vector: {record}"
    );
    assert!(
        summary.get("calls").is_none() && summary.get("call_cursors").is_none(),
        "status readers would decode every call: {summary}"
    );
    let mut expected = record.clone();
    expected.as_object_mut().unwrap().remove("calls");
    expected.as_object_mut().unwrap().remove("call_cursors");
    assert_eq!(summary, expected);
}
