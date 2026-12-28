//! What the runner's cut left out of a tool result (llm-runner §11.3.1): the counts are
//! recorded in the write that applies the call's answer, kept when the call's record is
//! tombstoned or pruned and across a restart, and served as the display row's
//! `ToolResultPart.cut`, apart from any display limits.
use super::stand_in::{binding_as, fixture, fixture_for, owner, Fixture};
use super::tests::send;
use super::*;
use cortexkit_role_llm_runner::tool_result_limit::ResultCut;
use store::tool_call_records::{CallState, ToolCallRecord, TOMBSTONE_KEPT_MS};

pub(super) fn record(key: &str, call: &str) -> ToolCallRecord {
    ToolCallRecord {
        tool_route: None,
        call_key: key.into(),
        tool_call_id: call.into(),
        incarnation: "run-1".into(),
        provider: "aft".into(),
        tool: "read".into(),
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

fn completed(text: &str) -> Value {
    json!({"outcome": "completed", "result": {"content": [{"type": "text", "text": text}]}})
}

/// Settle call `key` with `cut` as the runner's tool lane does.
fn settle(
    f: &Fixture,
    reference: &str,
    key: &str,
    incarnation: &str,
    cut: Option<ResultCut>,
) -> bool {
    f.runner
        .settle_tool_answer(
            reference,
            key,
            incarnation,
            1,
            CallAnswer {
                outcome: &completed("kept"),
                cut,
                hooked: None,
            },
        )
        .unwrap()
}

fn stored_cut(f: &Fixture, reference: &str, key: &str) -> Option<ResultCut> {
    f.runner
        .store
        .snapshot(reference, |tx| tx.result_cut(key))
        .unwrap()
}

/// Every display tool result of the session's history, by its call id, with `limits`.
async fn shown_results(
    f: &Fixture,
    binding: &Binding,
    limits: Option<Value>,
) -> BTreeMap<String, Value> {
    let mut params = json!({"limit": 50, "form": "display"});
    if let Some(limits) = limits {
        params["limits"] = limits;
    }
    let page = f.call(binding, "session.history", params).await.unwrap();
    let mut results = BTreeMap::new();
    for entry in page["messages"].as_array().unwrap() {
        for part in entry["row"]["parts"].as_array().into_iter().flatten() {
            if part.get("content").is_some() && part["tool_call_id"].is_string() {
                let id = part["tool_call_id"].as_str().unwrap().to_owned();
                assert!(
                    results.insert(id, part.clone()).is_none(),
                    "one result per call: {page}"
                );
            }
        }
    }
    results
}

fn limits() -> Value {
    json!({"arguments_bytes": 2, "result_bytes": 2, "error_result_bytes": 2})
}

#[tokio::test]
async fn a_reserved_step_shows_counts_only_after_settlement_and_journal_confirmation() {
    let mut f = fixture();
    let reference = owner().session_ref().unwrap();
    f.call(&owner(), "session.send", send("go", "go"))
        .await
        .unwrap();
    f.handover_finished(&reference).await;
    let key = "step-4/c/1";
    let slot = ResultJoin {
        call_key: key.into(),
        mid: "step-7".into(),
        part: "0".into(),
    };
    let call = record(key, "c/1");
    assert!(matches!(
        f.runner
            .record_new_tool_call(&reference, &call, Some("step-4"), Some(&slot), None)
            .unwrap(),
        NewCall::Recorded(_)
    ));
    let other = ResultJoin {
        mid: "step-8".into(),
        ..slot.clone()
    };
    assert!(matches!(
        f.runner
            .record_new_tool_call(&reference, &call, Some("step-4"), Some(&other), None)
            .unwrap(),
        NewCall::AlreadyRecorded
    ));
    let read = |f: &Fixture, mid: &str, id: &str, status: u64| {
        let body = json!({"id":mid, "role":"user", "kind":"tool", "status":status,
            "toolCallId":id, "toolName":"mcp_thalamus_read", "parts":[{"functionResponse":{
                "id":id,"name":"mcp_thalamus_read","response":{"output":"kept"}}}]});
        let codec = store::entry_codec::for_harness(host::ANTIGRAVITY).unwrap();
        let mut row = block_order::project(codec.profile(), &body, None).unwrap();
        f.runner
            .store
            .snapshot(&reference, |tx| {
                call_records::show_bound_cuts(tx, mid, codec, &body, &mut row)
            })
            .unwrap();
        let [cortexkit_role_llm_runner::display::DisplayPart::ToolResult(part)] =
            row.parts.as_slice()
        else {
            panic!("expected one result")
        };
        part.cut
    };
    let cut = ResultCut::new(0, 27);
    assert_eq!(read(&f, "step-7", "c/1", 3), None);
    assert!(!settle(&f, &reference, key, "stale", Some(cut)));
    assert_eq!(read(&f, "step-7", "c/1", 3), None);
    assert!(settle(&f, &reference, key, "run-1", Some(cut)));
    f.restart();
    assert_eq!(read(&f, "step-7", "c/1", 3), Some(cut));
    assert_eq!(read(&f, "step-8", "c/1", 3), None);
    assert_eq!(read(&f, "step-7", "other", 3), None);
    for status in [1, 4, 5, 6, 7, 12] {
        assert_eq!(read(&f, "step-7", "c/1", status), None);
    }
}

/// An OpenCode 2 reply holds each result in its call's own tool part, keyed by the
/// call's durable key `<message id>/<call id>`.
#[tokio::test]
async fn an_embedded_results_counts_are_served_after_tombstone_prune_and_restart() {
    let mut f = fixture();
    let reference = owner().session_ref().unwrap();
    f.call(&owner(), "session.send", send("go", "go"))
        .await
        .unwrap();
    f.handover_finished(&reference).await;
    f.observe(&reference).await;
    for call in ["call_cut", "call_zero", "call_whole", "call_stale"] {
        assert!(f
            .runner
            .record_tool_call(&reference, &record(&format!("msg_cut/{call}"), call))
            .unwrap());
    }
    let cut = ResultCut::new(0, 1);
    assert!(settle(
        &f,
        &reference,
        "msg_cut/call_cut",
        "run-1",
        Some(cut)
    ));
    // The first applied answer owns the counts: a duplicate delivery changes nothing.
    assert!(!settle(
        &f,
        &reference,
        "msg_cut/call_cut",
        "run-1",
        Some(ResultCut::new(9, 9))
    ));
    assert!(settle(
        &f,
        &reference,
        "msg_cut/call_zero",
        "run-1",
        Some(ResultCut::new(0, 0))
    ));
    assert!(settle(&f, &reference, "msg_cut/call_whole", "run-1", None));
    // A settlement for another sending applies nothing and records no counts.
    assert!(!settle(
        &f,
        &reference,
        "msg_cut/call_stale",
        "run-other",
        Some(ResultCut::new(5, 5))
    ));
    assert_eq!(stored_cut(&f, &reference, "msg_cut/call_stale"), None);
    assert!(settle(&f, &reference, "msg_cut/call_stale", "run-1", None));
    assert_eq!(stored_cut(&f, &reference, "msg_cut/call_cut"), Some(cut));
    assert_eq!(stored_cut(&f, &reference, "msg_cut/call_stale"), None);

    let tool = |id: &str, text: &str| {
        json!({"type": "tool", "id": id, "name": "read", "state": {"status": "completed",
            "input": {"filePath": "/x"}, "content": [{"type": "text", "text": text}]}})
    };
    let n = f.clock.load(std::sync::atomic::Ordering::SeqCst);
    f.host.push(json!({"id": "msg_cut", "type": "assistant",
        "time": {"created": n, "completed": n}, "finish": "tool-calls", "content": [
            tool("call_cut", "kept"), tool("call_zero", "kept"), tool("call_whole", "whole text"),
            tool("call_stale", "stale text")]}));
    f.observe(&reference).await;
    let state = |f: &Fixture, key: &str| {
        f.runner
            .tool_call_record(&reference, key)
            .unwrap()
            .map(|record| record.state)
    };
    assert_eq!(state(&f, "msg_cut/call_cut"), Some(CallState::Tombstone));

    let check = |results: &BTreeMap<String, Value>, limited: bool| {
        assert_eq!(
            results["call_cut"]["cut"],
            json!({"lines_omitted": 0, "bytes_omitted": 1}),
            "{results:?}"
        );
        assert_eq!(
            results["call_zero"]["cut"],
            json!({"lines_omitted": 0, "bytes_omitted": 0}),
            "{results:?}"
        );
        for uncut in ["call_whole", "call_stale"] {
            assert!(results[uncut].get("cut").is_none(), "{results:?}");
            // Display shortening sets only `truncated`.
            assert_eq!(results[uncut]["truncated"] == true, limited, "{results:?}");
        }
        assert_eq!(
            results["call_cut"]["truncated"] == true,
            limited,
            "{results:?}"
        );
    };
    check(&shown_results(&f, &owner(), None).await, false);
    check(&shown_results(&f, &owner(), Some(limits())).await, true);

    // The tombstones expire and their records go; the counts stay with the stored result.
    f.runner
        .store
        .prune_tool_call_tombstones(crate::now().0 + TOMBSTONE_KEPT_MS + 1)
        .unwrap();
    assert_eq!(state(&f, "msg_cut/call_cut"), None);
    f.restart();
    f.observe(&reference).await;
    check(&shown_results(&f, &owner(), None).await, false);
    check(&shown_results(&f, &owner(), Some(limits())).await, true);
}

/// A key recorded again (the call it named undone and its key reused) starts without the
/// earlier call's counts.
#[tokio::test]
async fn a_reused_key_never_inherits_an_earlier_cut() {
    let f = fixture();
    let reference = owner().session_ref().unwrap();
    f.call(&owner(), "session.send", send("go", "go"))
        .await
        .unwrap();
    f.handover_finished(&reference).await;
    let key = "msg_old/call_1";
    assert!(f
        .runner
        .record_tool_call(&reference, &record(key, "call_1"))
        .unwrap());
    assert!(settle(
        &f,
        &reference,
        key,
        "run-1",
        Some(ResultCut::new(3, 4))
    ));
    f.runner
        .store
        .write(&reference, |tx| {
            tx.tombstone_tool_calls(&[key.to_owned()], &[], 1)
        })
        .unwrap();
    // The record goes, as an expired tombstone's does; the counts stay with the result.
    f.store
        .with_conn(|conn| {
            conn.execute(
                "DELETE FROM harness_runner_tool_call WHERE call_key=?1",
                [key],
            )
        })
        .unwrap();
    assert_eq!(stored_cut(&f, &reference, key), Some(ResultCut::new(3, 4)));
    assert!(f
        .runner
        .record_tool_call(&reference, &record(key, "call_1"))
        .unwrap());
    assert_eq!(stored_cut(&f, &reference, key), None);
    assert!(settle(&f, &reference, key, "run-1", None));
    assert_eq!(stored_cut(&f, &reference, key), None);
}

/// A Pi call's result is an entry of its own, chained after the reply that made the
/// call. Intake binds the call's counts to that entry; a result whose call id a later
/// reply reused binds to the later reply's call only.
#[tokio::test]
async fn a_chained_results_counts_are_bound_at_intake_and_served_on_its_own_row() {
    let mut f = fixture_for(host::PI);
    let mut binding = owner();
    binding.identity = subc_protocol::BindIdentity::new(host::PI, "s1");
    let reference = binding.session_ref().unwrap();
    f.call(&binding, "session.send", send("go", "go"))
        .await
        .unwrap();
    f.handover_finished(&reference).await;
    f.observe(&reference).await;
    let session = f.runner.session(&reference).unwrap().unwrap().session;
    let key = |reply: &str| format!("{session}/{reply}/call_1");
    for reply in ["pa1", "pa2"] {
        assert!(f
            .runner
            .record_tool_call(&reference, &record(&key(reply), "call_1"))
            .unwrap());
    }
    assert!(settle(&f, &reference, &key("pa1"), "run-1", None));
    assert!(settle(
        &f,
        &reference,
        &key("pa2"),
        "run-1",
        Some(ResultCut::new(2, 7))
    ));
    let stamp = |s: u32| format!("2026-11-06T00:00:{s:02}.000Z");
    let reply = |id: &str, parent: &str, s: u32| {
        json!({"type": "message", "id": id, "parentId": parent, "timestamp": stamp(s),
            "message": {"role": "assistant", "stopReason": "toolUse", "content": [
                {"type": "toolCall", "id": "call_1", "name": "read", "arguments": {}}]}})
    };
    let result = |id: &str, parent: &str, s: u32| {
        json!({"type": "message", "id": id, "parentId": parent, "timestamp": stamp(s),
            "message": {"role": "toolResult", "toolCallId": "call_1", "toolName": "read",
                "isError": false, "content": [{"type": "text", "text": "kept"}]}})
    };
    {
        let mut sessions = f.host.sessions.lock().unwrap();
        let rows = &mut sessions.values_mut().next().unwrap().rows;
        // The stand-in writes the prompt in OpenCode 2's shape; Pi journals it as an entry.
        for row in rows.iter_mut() {
            let id = row["id"].clone();
            *row = json!({"type": "message", "id": id, "parentId": null,
                "timestamp": stamp(0), "message": {"role": "user", "content": "go"}});
        }
    }
    let prompt = f
        .host
        .session(|session| session.rows[0]["id"].as_str().unwrap().to_owned());
    f.host.push(reply("pa1", &prompt, 1));
    f.host.push(result("pr1", "pa1", 2));
    f.host.push(reply("pa2", "pr1", 3));
    f.host.push(result("pr2", "pa2", 4));
    f.observe(&reference).await;
    let bound = |f: &Fixture, mid: &str| {
        f.runner
            .store
            .snapshot(&reference, |tx| {
                tx.result_cuts_in(
                    mid,
                    store::entry_codec::for_harness(host::PI)?,
                    &Value::Null,
                )
            })
            .unwrap()
    };
    // The earlier reply's result never takes the later call's counts by its reused id.
    assert!(bound(&f, "pr1").is_empty());
    assert_eq!(
        bound(&f, "pr2"),
        BTreeMap::from([("0".to_owned(), ResultCut::new(2, 7))])
    );
    for _ in 0..2 {
        let page = f
            .call(
                &binding,
                "session.history",
                json!({"limit": 50, "form": "display",
                "limits": limits()}),
            )
            .await
            .unwrap();
        let rows: Vec<&Value> = page["messages"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|entry| entry["mid"] == "pr1" || entry["mid"] == "pr2")
            .collect();
        assert_eq!(rows.len(), 2, "{page}");
        for row in rows {
            let part = &row["row"]["parts"][0];
            if row["mid"] == "pr2" {
                assert_eq!(
                    part["cut"],
                    json!({"lines_omitted": 2, "bytes_omitted": 7}),
                    "{row}"
                );
            } else {
                assert!(part.get("cut").is_none(), "{row}");
            }
            assert_eq!(part["truncated"], true, "{row}");
        }
        f.restart();
        f.observe(&reference).await;
    }
}

/// A host that proves a stored result's call itself binds it through
/// [`Runner::bind_result_parts`]; a display row shows the counts only on the bound part
/// of the bound message, and a part bound twice shows none.
#[tokio::test]
async fn a_bound_part_shows_its_calls_counts_and_nothing_else_does() {
    use cortexkit_role_llm_runner::display;
    let f = fixture();
    let reference = owner().session_ref().unwrap();
    f.call(&owner(), "session.send", send("go", "go"))
        .await
        .unwrap();
    f.handover_finished(&reference).await;
    for (key, call) in [
        ("ans/toolu_1", "toolu_1"),
        ("ans/toolu_2", "toolu_2"),
        ("ans/toolu_3", "toolu_3"),
    ] {
        assert!(f
            .runner
            .record_tool_call(&reference, &record(key, call))
            .unwrap());
    }
    assert!(settle(
        &f,
        &reference,
        "ans/toolu_1",
        "run-1",
        Some(ResultCut::new(1, 2))
    ));
    assert!(settle(
        &f,
        &reference,
        "ans/toolu_2",
        "run-1",
        Some(ResultCut::new(3, 4))
    ));
    assert!(settle(
        &f,
        &reference,
        "ans/toolu_3",
        "run-1",
        Some(ResultCut::new(5, 6))
    ));
    let join = |key: &str, mid: &str, part: &str| ResultJoin {
        call_key: key.into(),
        mid: mid.into(),
        part: part.into(),
    };
    f.runner
        .bind_result_parts(
            &reference,
            &[
                join("ans/toolu_1", "user-1", "1"),
                // Bound twice to one part: ambiguous, so neither shows.
                join("ans/toolu_2", "user-1", "2"),
                join("ans/toolu_3", "user-1", "2"),
                // A second binding of a bound call keeps its first.
                join("ans/toolu_1", "user-9", "0"),
            ],
        )
        .unwrap();
    let body = json!({"role": "user", "content": [
        {"type": "text", "text": "hi"},
        {"type": "tool_result", "tool_use_id": "toolu_1", "content": "kept"},
        {"type": "tool_result", "tool_use_id": "toolu_2", "content": "kept"}]});
    let mut row = display::anthropic_messages(&body, None).unwrap();
    let mut other = row.clone();
    f.runner
        .store
        .snapshot(&reference, |tx| {
            let codec = store::entry_codec::for_harness(host::CLAUDE_CODE)?;
            call_records::show_bound_cuts(tx, "user-1", codec, &Value::Null, &mut row)?;
            call_records::show_bound_cuts(tx, "user-9", codec, &Value::Null, &mut other)
        })
        .unwrap();
    let cuts = |row: &display::DisplayRow| -> Vec<Option<ResultCut>> {
        row.parts
            .iter()
            .filter_map(|part| match part {
                display::DisplayPart::ToolResult(result) => Some(result.cut),
                _ => None,
            })
            .collect()
    };
    assert_eq!(cuts(&row), vec![Some(ResultCut::new(1, 2)), None]);
    assert_eq!(cuts(&other), vec![None, None]);
}

/// A Pi session on the stand-in host, its prompt journaled as Pi writes it: the fixture,
/// its binding, its reference, how its calls are keyed by reply and call id, and the
/// prompt's entry id.
async fn pi_session() -> (Fixture, Binding, String, String, String) {
    let f = fixture_for(host::PI);
    let mut binding = owner();
    binding.identity = subc_protocol::BindIdentity::new(host::PI, "s1");
    let reference = binding.session_ref().unwrap();
    f.call(&binding, "session.send", send("go", "go"))
        .await
        .unwrap();
    f.handover_finished(&reference).await;
    f.observe(&reference).await;
    {
        let mut sessions = f.host.sessions.lock().unwrap();
        let rows = &mut sessions.values_mut().next().unwrap().rows;
        // The stand-in writes the prompt in OpenCode 2's shape; Pi journals it as an entry.
        for row in rows.iter_mut() {
            let id = row["id"].clone();
            *row = json!({"type": "message", "id": id, "parentId": null,
                "timestamp": pi_stamp(0), "message": {"role": "user", "content": "go"}});
        }
    }
    let prompt = f
        .host
        .session(|session| session.rows[0]["id"].as_str().unwrap().to_owned());
    let session = f.runner.session(&reference).unwrap().unwrap().session;
    (f, binding, reference, session, prompt)
}

fn pi_stamp(s: u32) -> String {
    format!("2026-11-06T00:00:{s:02}.000Z")
}

fn pi_reply(id: &str, parent: &str, s: u32, calls: &[&str]) -> Value {
    let calls: Vec<Value> = calls
        .iter()
        .map(|call| json!({"type": "toolCall", "id": call, "name": "read", "arguments": {}}))
        .collect();
    json!({"type": "message", "id": id, "parentId": parent, "timestamp": pi_stamp(s),
        "message": {"role": "assistant", "stopReason": "toolUse", "content": calls}})
}

fn pi_result(id: &str, parent: &str, s: u32, call: &str) -> Value {
    json!({"type": "message", "id": id, "parentId": parent, "timestamp": pi_stamp(s),
        "message": {"role": "toolResult", "toolCallId": call, "toolName": "read",
            "isError": false, "content": [{"type": "text", "text": "kept"}]}})
}

fn pi_user(id: &str, parent: &str, s: u32) -> Value {
    json!({"type": "message", "id": id, "parentId": parent, "timestamp": pi_stamp(s),
        "message": {"role": "user", "content": "meanwhile"}})
}

/// How a call handed back early is recorded, for a test's call `key`.
fn handed_back(key: &str) -> crate::native_tools::HandedBack {
    crate::native_tools::HandedBack {
        call: cortexkit_role_llm_runner::call_yield::YieldedCall::new("module", key),
        provider: "aft".into(),
        tool: "read".into(),
        scope: serde_json::from_value(
            json!({"owner": "reserved:prefrontal-core", "ref": "scope", "epoch": 1}),
        )
        .unwrap(),
        dispatch_epoch: None,
    }
}

/// Record call `key` (model id `call`) and settle it with `cut`.
fn cut_call(f: &Fixture, reference: &str, key: &str, call: &str, cut: Option<ResultCut>) {
    assert!(f
        .runner
        .record_tool_call(reference, &record(key, call))
        .unwrap());
    assert!(settle(f, reference, key, "run-1", cut));
}

fn bound_in(f: &Fixture, reference: &str, mid: &str) -> BTreeMap<String, ResultCut> {
    f.runner
        .store
        .snapshot(reference, |tx| {
            tx.result_cuts_in(
                mid,
                store::entry_codec::for_harness(host::PI)?,
                &Value::Null,
            )
        })
        .unwrap()
}

fn only_part(cut: ResultCut) -> BTreeMap<String, ResultCut> {
    BTreeMap::from([("0".to_owned(), cut)])
}

/// Keep the host's first `n` messages, as a person's undo on the host leaves them.
fn host_keeps(f: &Fixture, n: usize) {
    let mut sessions = f.host.sessions.lock().unwrap();
    sessions.values_mut().next().unwrap().rows.truncate(n);
}

/// Cut the session's line back to just before entry `mid`, as an undo cuts in place.
fn cut_line_before(f: &Fixture, reference: &str, mid: &str) -> Vec<String> {
    let lineage = f.runner.session(reference).unwrap().unwrap().lineage;
    f.runner
        .store
        .write(reference, |tx| {
            let end = tx.entry_catalog(&lineage)?.end;
            let keep_end = tx.entry_ordinal(&lineage, mid)?.expect("a stored entry");
            let cut = store::truncate::LineCut {
                lineage: lineage.clone(),
                end,
                keep_end,
            };
            match tx.truncate_line(&cut, crate::now().0)? {
                store::truncate::CutOutcome::Cut(removed) => Ok(removed),
                other => panic!("the line wasn't cut: {other:?}"),
            }
        })
        .unwrap()
}

/// A Pi result binds only when its chain is proven from the line's index: its parent is
/// the entry stored right before it, and only results of the same reply stand between it
/// and that reply. A sibling result chained after an earlier result binds; a result
/// stored after a person's message binds nothing, whichever entry it names as parent.
#[tokio::test]
async fn a_chained_result_binds_only_after_its_reply_or_a_sibling_result() {
    let (mut f, binding, reference, session, prompt) = pi_session().await;
    let key = |reply: &str, call: &str| format!("{session}/{reply}/{call}");
    for (reply, call) in [
        ("pa", "call_1"),
        ("pa", "call_2"),
        ("pb", "call_3"),
        ("pc", "call_4"),
    ] {
        cut_call(
            &f,
            &reference,
            &key(reply, call),
            call,
            Some(ResultCut::new(1, 2)),
        );
    }
    f.host
        .push(pi_reply("pa", &prompt, 1, &["call_1", "call_2"]));
    f.host.push(pi_result("pr1", "pa", 2, "call_1"));
    // A sibling: chained after the reply's first result.
    f.host.push(pi_result("pr2", "pr1", 3, "call_2"));
    f.host.push(pi_reply("pb", "pr2", 4, &["call_3"]));
    f.host.push(pi_user("u1", "pb", 5));
    // Chained after a person's message, not after a result of `pb`.
    f.host.push(pi_result("pr3", "u1", 6, "call_3"));
    f.host.push(pi_reply("pc", "pr3", 7, &["call_4"]));
    f.host.push(pi_user("u2", "pc", 8));
    // Names the reply as its parent, but a person's message was stored in between.
    f.host.push(pi_result("pr4", "pc", 9, "call_4"));
    f.observe(&reference).await;
    for _ in 0..2 {
        let cut = only_part(ResultCut::new(1, 2));
        assert_eq!(bound_in(&f, &reference, "pr1"), cut);
        assert_eq!(bound_in(&f, &reference, "pr2"), cut);
        assert!(bound_in(&f, &reference, "pr3").is_empty());
        assert!(bound_in(&f, &reference, "pr4").is_empty());
        let shown = shown_results(&f, &binding, None).await;
        assert_eq!(
            shown["call_2"]["cut"],
            json!({"lines_omitted": 1, "bytes_omitted": 2}),
            "{shown:?}"
        );
        assert!(shown["call_3"].get("cut").is_none(), "{shown:?}");
        f.restart();
        f.observe(&reference).await;
    }
}

/// Two stored results claiming one call make it ambiguous: neither shows its counts,
/// and nothing binds it again. Taking in the same result again is not a second claim.
#[tokio::test]
async fn a_call_two_results_claim_shows_its_counts_on_neither() {
    let (mut f, _binding, reference, session, prompt) = pi_session().await;
    let key = format!("{session}/pd/call_5");
    cut_call(&f, &reference, &key, "call_5", Some(ResultCut::new(4, 5)));
    let first = pi_result("pr5", "pd", 2, "call_5");
    f.host.push(pi_reply("pd", &prompt, 1, &["call_5"]));
    f.host.push(first.clone());
    f.observe(&reference).await;
    assert_eq!(
        bound_in(&f, &reference, "pr5"),
        only_part(ResultCut::new(4, 5))
    );
    // The same result taken in again (a re-read after a restart) keeps its counts.
    let session_record = f.runner.session(&reference).unwrap().unwrap();
    f.runner
        .store
        .write(&reference, |tx| {
            let codec = store::entry_codec::for_session(&session_record)?;
            call_records::bind_chained_result(
                tx,
                codec,
                &call_identity::CallKeys::of(&session_record),
                &session_record.lineage,
                "pr5",
                &first,
            )
        })
        .unwrap();
    assert_eq!(
        bound_in(&f, &reference, "pr5"),
        only_part(ResultCut::new(4, 5))
    );
    f.host.push(pi_result("pr6", "pr5", 3, "call_5"));
    f.observe(&reference).await;
    for _ in 0..2 {
        assert!(bound_in(&f, &reference, "pr5").is_empty());
        assert!(bound_in(&f, &reference, "pr6").is_empty());
        assert_eq!(stored_cut(&f, &reference, &key), None);
        f.restart();
        f.observe(&reference).await;
    }
}

/// Withdrawing an ambiguous call's counts keeps the result format a late reply to it
/// still needs.
#[tokio::test]
async fn withdrawing_a_cut_keeps_the_calls_format_proof() {
    use crate::native_tools::result_intake::Format;
    let f = fixture();
    let reference = owner().session_ref().unwrap();
    f.call(&owner(), "session.send", send("go", "go"))
        .await
        .unwrap();
    f.handover_finished(&reference).await;
    let key = "msg_p/call_p";
    assert!(f
        .runner
        .record_tool_call(&reference, &record(key, "call_p"))
        .unwrap());
    let attempt = || store::tool_result::ResultDispatch {
        incarnation: "run-1",
        dispatches: 1,
        provider_key: key,
    };
    f.runner
        .store
        .write(&reference, |tx| {
            tx.record_result_dispatch(key, "aft", "pin", attempt(), Format::V1, 1)?;
            tx.record_result_cut(key, ResultCut::new(1, 1))?;
            assert!(tx.bind_result_part(key, "user-1", "0")?);
            tx.withdraw_result_cut(key)
        })
        .unwrap();
    f.runner
        .store
        .snapshot(&reference, |tx| {
            assert_eq!(tx.result_cut(key)?, None);
            assert_eq!(tx.result_binding(key)?, None);
            assert!(tx
                .result_cuts_in(
                    "user-1",
                    store::entry_codec::for_harness(host::PI)?,
                    &Value::Null
                )?
                .is_empty());
            assert_eq!(tx.result_dispatch_format(key, attempt())?, Format::V1);
            Ok(())
        })
        .unwrap();
}

/// An undo that cuts Pi entries in place: a removed result takes its call's counts with
/// it, so a result stored again under the same id shows none; a removed reply takes the
/// counts of the calls it made, keyed under the session's name, whether or not their
/// results were stored; a call keyed again later starts with none. What the undo keeps
/// keeps its counts, also past its tombstone's expiry, and erasing the session's content
/// takes the rest.
#[tokio::test]
async fn an_undo_removes_the_counts_of_removed_pi_calls_and_results() {
    use crate::native_tools::result_intake::Format;
    let (mut f, _binding, reference, session, prompt) = pi_session().await;
    let key = |reply: &str, call: &str| format!("{session}/{reply}/{call}");
    cut_call(
        &f,
        &reference,
        &key("pa", "call_1"),
        "call_1",
        Some(ResultCut::new(1, 1)),
    );
    let pb_key = key("pb", "call_2");
    let attempt = || store::tool_result::ResultDispatch {
        incarnation: "run-1",
        dispatches: 1,
        provider_key: &pb_key,
    };
    // `pb`'s call was handed back, and its late reply is still owed: the format proof
    // that reply needs outlives the call's stored interim result.
    assert!(f
        .runner
        .record_tool_call(&reference, &record(&pb_key, "call_2"))
        .unwrap());
    f.runner
        .store
        .write(&reference, |tx| {
            tx.record_result_dispatch(&pb_key, "aft", "pin", attempt(), Format::V1, 1)
        })
        .unwrap();
    assert!(f
        .runner
        .settle_yielded_answer(
            &reference,
            &pb_key,
            "run-1",
            1,
            CallAnswer {
                outcome: &completed("interim"),
                cut: Some(ResultCut::new(2, 2)),
                hooked: None,
            },
            &handed_back(&pb_key),
        )
        .unwrap());
    f.host.push(pi_reply("pa", &prompt, 1, &["call_1"]));
    f.host.push(pi_result("pr1", "pa", 2, "call_1"));
    f.host.push(pi_reply("pb", "pr1", 3, &["call_2"]));
    f.host.push(pi_result("pr2", "pb", 4, "call_2"));
    f.observe(&reference).await;
    assert_eq!(
        bound_in(&f, &reference, "pr1"),
        only_part(ResultCut::new(1, 1))
    );
    assert_eq!(
        bound_in(&f, &reference, "pr2"),
        only_part(ResultCut::new(2, 2))
    );
    // The tombstones expire: the counts stay with their stored results.
    f.runner
        .store
        .prune_tool_call_tombstones(crate::now().0 + TOMBSTONE_KEPT_MS + 1)
        .unwrap();
    assert_eq!(
        bound_in(&f, &reference, "pr1"),
        only_part(ResultCut::new(1, 1))
    );

    // Undo the result alone: the reply that made the call stays.
    let kept = f.host.session(|session| session.rows.len()) - 1;
    host_keeps(&f, kept);
    assert_eq!(cut_line_before(&f, &reference, "pr2"), vec!["pr2"]);
    assert_eq!(stored_cut(&f, &reference, &pb_key), None);
    assert!(bound_in(&f, &reference, "pr2").is_empty());
    let format = f
        .runner
        .store
        .snapshot(&reference, |tx| {
            tx.result_dispatch_format(&pb_key, attempt())
        })
        .unwrap();
    assert_eq!(format, Format::V1, "the late reply's format stays");
    // A result stored again under the removed one's id shows nothing.
    f.host.push(pi_result("pr2", "pb", 5, "call_2"));
    f.observe(&reference).await;
    assert!(bound_in(&f, &reference, "pr2").is_empty());

    // A call whose result isn't stored yet, then an undo of its reply and everything
    // after `pa`'s result.
    cut_call(
        &f,
        &reference,
        &key("pc", "call_3"),
        "call_3",
        Some(ResultCut::new(3, 3)),
    );
    f.host.push(pi_reply("pc", "pr2", 6, &["call_3"]));
    f.observe(&reference).await;
    let kept = f.host.session(|session| session.rows.len()) - 3;
    host_keeps(&f, kept);
    assert_eq!(
        cut_line_before(&f, &reference, "pb"),
        vec!["pb", "pr2", "pc"]
    );
    for removed in [key("pb", "call_2"), key("pc", "call_3")] {
        let left: i64 = f
            .store
            .with_read(|conn| {
                conn.query_row(
                    "SELECT COUNT(*) FROM harness_runner_tool_result WHERE session_ref=?1 AND call_key=?2",
                    rusqlite::params![reference, removed],
                    |row| row.get(0),
                )
            })
            .unwrap();
        assert_eq!(left, 0, "{removed}");
    }
    assert_eq!(
        bound_in(&f, &reference, "pr1"),
        only_part(ResultCut::new(1, 1))
    );
    // The same reply id written again, its call answered again whole: the record the
    // undo left doesn't carry the removed counts back.
    f.host.push(pi_reply("pc", "pr1", 7, &["call_3"]));
    f.host.push(pi_result("pr3", "pc", 8, "call_3"));
    f.observe(&reference).await;
    f.restart();
    f.observe(&reference).await;
    assert!(bound_in(&f, &reference, "pr3").is_empty());
    assert_eq!(
        bound_in(&f, &reference, "pr1"),
        only_part(ResultCut::new(1, 1))
    );

    // Erasing the session's content takes every row.
    f.runner
        .store
        .write(&reference, |tx| tx.erase_session_tables())
        .unwrap();
    let left: i64 = f
        .store
        .with_read(|conn| {
            conn.query_row(
                "SELECT COUNT(*) FROM harness_runner_tool_result WHERE session_ref=?1",
                [&reference],
                |row| row.get(0),
            )
        })
        .unwrap();
    assert_eq!(left, 0);
}

#[tokio::test]
async fn cut_fact_write_failure_rolls_back_the_answer_and_a_replayed_duplicate_cannot_win() {
    let mut f = fixture();
    let reference = owner().session_ref().unwrap();
    f.call(&owner(), "session.send", send("go", "go"))
        .await
        .unwrap();
    f.handover_finished(&reference).await;
    let key = "msg_atomic/call";
    assert!(f
        .runner
        .record_tool_call(&reference, &record(key, "call"))
        .unwrap());

    let sql = |f: &Fixture, sql: &str| {
        f.store
            .with_conn_fenced(|tx| tx.execute_batch(sql))
            .unwrap();
    };
    sql(
        &f,
        "CREATE TRIGGER reject_cut BEFORE INSERT ON harness_runner_tool_result
         WHEN NEW.lines_omitted IS NOT NULL BEGIN SELECT RAISE(ABORT,'cut fact rejected'); END",
    );
    let answer = |f: &Fixture, text: &str, cut| {
        f.runner.settle_tool_answer(
            &reference,
            key,
            "run-1",
            1,
            CallAnswer {
                outcome: &completed(text),
                cut: Some(cut),
                hooked: None,
            },
        )
    };
    let recorded = |f: &Fixture| f.runner.tool_call_record(&reference, key).unwrap().unwrap();
    assert!(answer(&f, "rolled back", ResultCut::new(1, 7)).is_err());
    assert_eq!(recorded(&f).state, CallState::Dispatched);
    assert_eq!(recorded(&f).outcome, None);
    assert_eq!(stored_cut(&f, &reference, key), None);

    sql(&f, "DROP TRIGGER reject_cut");
    assert!(answer(&f, "first committed answer", ResultCut::new(0, 1)).unwrap());
    f.restart();
    assert!(!answer(&f, "duplicate", ResultCut::new(2, 9)).unwrap());
    assert_eq!(
        recorded(&f).outcome,
        Some(completed("first committed answer"))
    );
    assert_eq!(stored_cut(&f, &reference, key), Some(ResultCut::new(0, 1)));
}

#[tokio::test]
async fn a_late_notice_riding_another_result_leaves_both_calls_cut_facts_alone() {
    let f = fixture();
    let reference = owner().session_ref().unwrap();
    f.call(&owner(), "session.send", send("go", "go"))
        .await
        .unwrap();
    f.handover_finished(&reference).await;
    f.observe(&reference).await;
    f.runner
        .store
        .write(&reference, |tx| {
            let mut session: SessionRecord = tx.session()?.unwrap();
            session.senders = serde_json::from_value(json!([{"module":"aft"}])).unwrap();
            tx.put_session(&session, f.runner.now())
        })
        .unwrap();
    let carrier = "msg_other/call_other";
    let origin = "msg_old/call_old";
    for (key, cut) in [(carrier, Some(ResultCut::new(0, 3))), (origin, None)] {
        assert!(f
            .runner
            .record_tool_call(&reference, &record(key, key))
            .unwrap());
        assert!(settle(&f, &reference, key, "run-1", cut));
    }
    let notice = "The earlier call finished.\n[The runner cut this result: 2 more lines (9 bytes) were left out.]";
    let queued = f
        .call(
            &binding_as("aft"),
            "session.send",
            json!({
                "prompt":notice, "send_id":"call_yield:msg_old/call_old", "notice":true,
                "delivery":["tool_result"],
            }),
        )
        .await
        .unwrap();
    assert_eq!(queued["state"], "pending");
    f.runner
        .land_request_rides_on(
            &reference,
            None,
            Some(&request_rides::RequestCarrier {
                mid: "msg_other".into(),
                part: 0,
                call_key: carrier.into(),
                result: ("msg_other".into(), 0),
            }),
        )
        .await
        .unwrap();
    let rides = f
        .runner
        .rides_on_call(&reference, "msg_other", carrier)
        .unwrap();
    assert_eq!(rides.len(), 1);
    assert!(rides[0].to_string().contains(&json!(notice).to_string()));
    assert_eq!(
        stored_cut(&f, &reference, carrier),
        Some(ResultCut::new(0, 3))
    );
    assert_eq!(stored_cut(&f, &reference, origin), None);
}

/// A yielded call's counts belong to its interim answer, not its later notice.
#[tokio::test]
async fn a_yielded_calls_first_answer_owns_its_counts() {
    let mut f = fixture();
    let reference = owner().session_ref().unwrap();
    f.call(&owner(), "session.send", send("go", "go"))
        .await
        .unwrap();
    f.handover_finished(&reference).await;
    let interim = completed("interim");
    let cases = [
        ("msg_y/cut", Some(ResultCut::new(0, 3))),
        ("msg_y/uncut", None),
    ];
    for (key, first_cut) in cases {
        assert!(f
            .runner
            .record_tool_call(&reference, &record(key, key))
            .unwrap());
        let yielded = |cut| {
            f.runner
                .settle_yielded_answer(
                    &reference,
                    key,
                    "run-1",
                    1,
                    CallAnswer {
                        outcome: &interim,
                        cut,
                        hooked: None,
                    },
                    &handed_back(key),
                )
                .unwrap()
        };
        assert!(yielded(first_cut));
        assert!(!yielded(Some(ResultCut::new(7, 7))), "handed back once");
        assert!(!settle(
            &f,
            &reference,
            key,
            "run-1",
            Some(ResultCut::new(8, 8))
        ));
        f.runner.yielded_call_noticed(&reference, key).unwrap();
    }
    f.restart();
    assert!(f.runner.waiting_notices().unwrap().is_empty());
    for (key, first_cut) in cases {
        let replayed = f.runner.tool_call_record(&reference, key).unwrap().unwrap();
        assert_eq!(replayed.outcome.as_ref(), Some(&interim));
        assert_eq!(stored_cut(&f, &reference, key), first_cut);
    }
}
