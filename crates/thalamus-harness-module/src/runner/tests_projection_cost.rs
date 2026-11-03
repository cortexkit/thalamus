//! Transcript-body counters for `session.read`, `run.status`, `run.result` and
//! tool-result landing over 20,000 stored entries, read through the real dispatch path.
//!
//! Each dispatch pays a bounded observation and tag catch-up before it reads.
//! The counters of one observation that finds nothing new are taken first,
//! so each operation's own reads are what it adds on top of that.
use super::super::store::entries::{take_visits, EntryInput, SourceCheckpoint, Visits};
use super::*;

/// Fails unless `check` holds: the bounded-work claims this test makes.
fn bounded(check: bool, what: &str) {
    assert!(check, "{what}");
}

/// Store real-shaped assistant entries after the session's existing ones until the
/// newest is ordinal `count` (numbering starts at 1), and give the host the same rows. The sizes repeat 60 × 512 B, 30 × 4 KiB, 9 × 32 KiB and
/// 1 × 600 KB per hundred.
fn seed(f: &Fixture, count: usize) {
    let key = owner().session_ref().unwrap();
    let session = f.runner.session(&key).unwrap().unwrap();
    f.runner
        .store
        .write(&key, |tx| {
            let start = tx.entry_catalog(&session.lineage)?.end as usize;
            let owner = tx.newest_entry_run(&session.lineage)?.flatten();
            let mut rows = Vec::with_capacity(100);
            for ordinal in start..=count {
                let mid = format!("seed-{ordinal}");
                let text = "x".repeat(match ordinal % 100 {
                    0..=59 => 512,
                    60..=89 => 4096,
                    90..=98 => 32768,
                    _ => 600_000,
                });
                let raw = json!({"info":{"id":mid,"role":"assistant","time":{"created":ordinal,"completed":ordinal},"finish":"stop","providerID":"anthropic","modelID":"claude-opus-5","tokens":{"input":ordinal % 7,"output":1,"reasoning":0,"cache":{"read":0,"write":0}}},"parts":[{"id":format!("part-{ordinal}"),"type":"text","text":text}]}).to_string();
                rows.push((ordinal, mid, raw));
                if rows.len() < 100 && ordinal < count { continue; }
                let inputs: Vec<_> = rows.iter().map(|(ordinal, mid, raw)| EntryInput {
                        mid,
                        raw,
                        written_at: *ordinal as u64,
                        role: "assistant",
                        parent_mid: None,
                        origin: "host",
                        host_semantic_digest: "seed",
                        entry_digest: "seed",
                        run_id: owner.as_deref(),
                        delivered_as: None,
                        anchor_mid: None,
                        tag_rendered: false,
                    }).collect();
                tx.append_entries(
                    &session.lineage,
                    &inputs,
                    SourceCheckpoint::default(),
                )?;
                for (_, _, raw) in &rows { f.host.push_raw(raw); }
                rows.clear();
            }
            assert_eq!(tx.entry_catalog(&session.lineage)?.end as usize, count + 1);
            Ok(())
        })
        .unwrap();
}

fn report(name: &str, visits: &Visits) {
    eprintln!("ENTRY_COST {name} rows=20000 {visits:?}");
}

#[tokio::test]
async fn projection_reader_costs_at_20000() {
    let h = super::compaction_tests::hosted();
    let first = h.admit().await;
    h.read().await;
    seed(&h.f, 20_000);
    let key = h.session_ref();
    // The first observation attributes the seeded rows to the first run and tags them.
    h.f.observe(&key).await;
    take_visits();
    h.f.observe(&key).await;
    let observe = take_visits();
    report("observe_noop", &observe);
    bounded(
        observe.written_rows == 0,
        "a repeated observation wrote entries",
    );

    let page =
        h.f.call(
            &owner(),
            "session.read",
            json!({"from_ordinal":100,"limit":100,"max_bytes":4_000_000}),
        )
        .await
        .unwrap();
    let read = take_visits();
    assert_eq!(page["messages"].as_array().unwrap().len(), 100);
    assert_eq!(page["messages"][0]["mid"], "seed-100");
    assert_eq!(page["messages"][99]["mid"], "seed-199");
    assert_eq!(page["messages"][0]["run"]["run_id"], first["run_id"]);
    assert_eq!(page["next_from_ordinal"], 200);
    report("read100", &read);
    bounded(
        read.body_rows <= observe.body_rows + 101 && read.rebuild_rows == observe.rebuild_rows,
        "session.read visited an unserved transcript entry",
    );

    let run = json!({"run_id": first["run_id"]});
    let status = h.f.call(&owner(), "run.status", run.clone()).await.unwrap();
    let status_visits = take_visits();
    assert_eq!(status["state"], "completed");
    // The admitted turn's answer plus every seeded step, each one input token per
    // `ordinal % 7` and one output token.
    let seeded: u64 = (3..=20_000u64).map(|n| n % 7).sum();
    assert_eq!(status["usage"]["steps"], 20_000 - 2 + 1);
    assert_eq!(status["usage"]["input_tokens"], seeded);
    assert_eq!(status["usage"]["output_tokens"], 20_000 - 2);
    assert_eq!(status["final_step_finish_reason"], "stop");
    report("status", &status_visits);
    bounded(
        status_visits.body_rows == observe.body_rows
            && status_visits.rebuild_rows == observe.rebuild_rows,
        "run.status read transcript bodies of its own",
    );

    let result = h.f.call(&owner(), "run.result", run).await.unwrap();
    let result_visits = take_visits();
    assert_eq!(result["usage"], status["usage"]);
    assert_eq!(result["final_message"]["mid"], "seed-20000");
    assert_eq!(result["final_message"]["ordinal"], 20_000);
    report("result", &result_visits);
    bounded(
        result_visits.body_rows == observe.body_rows + 1
            && result_visits.rebuild_rows == observe.rebuild_rows,
        "run.result read more than its final message",
    );

    // A second turn calls a tool; a send held for its result lands at the next step.
    h.f.call(&owner(), "session.send", send("again", "second"))
        .await
        .unwrap();
    let parent = h.f.host.session(|s| {
        s.rows
            .iter()
            .rev()
            .map(|r| serde_json::from_str::<Value>(r).unwrap())
            .find(|r| r["info"]["role"] == "user")
            .unwrap()["info"]["id"]
            .clone()
    });
    let tool = |status: &str| {
        let mut state = json!({"status": status, "input": {"call": "c1"}});
        if status == "completed" {
            state["output"] = json!("result of c1");
        }
        json!({"id": "p-c1", "type": "tool", "callID": "c1", "tool": "read", "state": state})
    };
    h.f.host.push_raw(&json!({"info": {"id": "t1", "role": "assistant", "parentID": parent, "time": {"created": 5}}, "parts": [tool("running")]}).to_string());
    let reply =
        h.f.call(
            &owner(),
            "session.send",
            json!({"send_id": "rides", "prompt": "reminder rides", "delivery": ["tool_result", "steer", "idle_start"]}),
        )
        .await
        .unwrap();
    assert_eq!(reply["state"], "pending", "{reply}");
    {
        let id = h.f.host.only();
        let mut sessions = h.f.host.sessions.lock().unwrap();
        let rows = &mut sessions.get_mut(&id).unwrap().rows;
        let at = rows.len() - 1;
        rows[at] = json!({"info": {"id": "t1", "role": "assistant", "parentID": parent, "finish": "tool-calls", "time": {"created": 5, "completed": 6}}, "parts": [tool("completed")]}).to_string();
        rows.push(json!({"info": {"id": "t2", "role": "assistant", "parentID": parent, "time": {"created": 7}}, "parts": []}).to_string());
    }
    h.f.observe(&key).await;
    let count = |h: &super::compaction_tests::Hosted| {
        let session = h.f.runner.session(&key).unwrap().unwrap();
        h.f.runner
            .store
            .read(&key, |tx| tx.entry_catalog(&session.lineage))
            .unwrap()
            .end
    };
    let before = count(&h);
    take_visits();
    let rendered =
        h.f.runner
            .tool_result_step(
                &key,
                crate::runner::tool_result::Rendered {
                    version: 1,
                    edits: vec![],
                },
            )
            .await
            .unwrap()
            .expect("the landing kept the lineage");
    let landing = take_visits();
    assert_eq!(count(&h), before + 1, "the send's entry was not appended");
    assert!(rendered.edits.iter().any(|e| matches!(e, crate::bridge::shim::Edit::Append { mid, text, .. } if mid == "t1" && text.ends_with("reminder rides"))), "{:?}", rendered.edits);
    report("tool_result_landing", &landing);
    bounded(
        landing.written_rows == 1,
        "landing rewrote existing entries",
    );
    let replay =
        h.f.runner
            .tool_result_step(
                &key,
                crate::runner::tool_result::Rendered {
                    version: 1,
                    edits: vec![],
                },
            )
            .await
            .unwrap()
            .expect("the landing kept the lineage");
    let replay_visits = take_visits();
    assert_eq!(replay.edits, rendered.edits);
    report("tool_result_replay", &replay_visits);
    bounded(
        replay_visits.body_rows == 0 && replay_visits.rebuild_rows == 0,
        "tool-result replay read transcript bodies",
    );
}
