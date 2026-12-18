//! What the runner's cut left out of a tool result (llm-runner §11.3.1): the counts are
//! recorded in the write that applies the call's answer, kept when the call's record is
//! tombstoned or pruned and across a restart, and served as the display row's
//! `ToolResultPart.cut`, apart from any display limits.
use super::stand_in::{fixture, fixture_for, owner, Fixture};
use super::tests::send;
use super::*;
use cortexkit_role_llm_runner::tool_result_limit::ResultCut;
use store::tool_call_records::{CallState, ToolCallRecord, TOMBSTONE_KEPT_MS};

fn record(key: &str, call: &str) -> ToolCallRecord {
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
            .snapshot(&reference, |tx| tx.result_cuts_in(mid))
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
            call_records::show_bound_cuts(tx, "user-1", &mut row)?;
            call_records::show_bound_cuts(tx, "user-9", &mut other)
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
