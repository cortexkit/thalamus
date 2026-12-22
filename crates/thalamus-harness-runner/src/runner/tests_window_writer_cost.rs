//! Measure one native-window append, excluding fixture construction and observation.
use super::{stand_in, store::tool_call_records::TOMBSTONE_KEPT_MS};
use crate::bridge::shim_v4::{Batch, Message};
use rusqlite::{
    params,
    trace::{TraceEvent, TraceEventCodes},
    StatementStatus,
};
use serde_json::json;
use std::{cell::RefCell, collections::BTreeMap, sync::atomic::Ordering, time::Duration};

mod journal_hosts;

#[derive(Default)]
struct Cost {
    in_callback: bool,
    elapsed: Duration,
    vm_steps: i32,
    prune: Vec<(String, i32)>,
    /// How often each statement ran, and the instructions all its runs took.
    statements: BTreeMap<String, (u32, i64)>,
    /// Send, run and call records decoded.
    decoded: [u64; 3],
    /// The journal to count body reads of, how many it had served when the callback began,
    /// and the bodies read inside the callback.
    journal: Option<std::sync::Arc<journal_hosts::Journal>>,
    bodies_before: usize,
    bodies: usize,
}

thread_local! {
    static MEASURE: RefCell<Option<Cost>> = const { RefCell::new(None) };
}

pub(super) fn start_callback(caller: &str) {
    if caller.ends_with("window_ingest.rs") {
        MEASURE.with_borrow_mut(|probe| {
            if let Some(cost) = probe {
                cost.in_callback = true;
                if let Some(journal) = &cost.journal {
                    super::store::records::take_cost();
                    cost.bodies_before = journal.read.load(Ordering::SeqCst);
                }
            }
        });
    }
}

pub(super) fn finish_callback(elapsed: Duration) {
    MEASURE.with_borrow_mut(|probe| {
        if let Some(cost) = probe.as_mut().filter(|cost| cost.in_callback) {
            cost.in_callback = false;
            cost.elapsed += elapsed;
            if let Some(journal) = &cost.journal {
                let decoded = super::store::records::take_cost().decoded;
                for (total, more) in cost.decoded.iter_mut().zip(decoded) {
                    *total += more;
                }
                cost.bodies += journal.read.load(Ordering::SeqCst) - cost.bodies_before;
            }
        }
    });
}

fn trace(event: TraceEvent<'_>) {
    if let TraceEvent::Profile(stmt, _) = event {
        MEASURE.with_borrow_mut(|probe| {
            if let Some(cost) = probe.as_mut().filter(|cost| cost.in_callback) {
                let steps = stmt.get_status(StatementStatus::VmStep);
                cost.vm_steps += steps;
                let sql = stmt.sql();
                let (runs, total) = cost.statements.entry(sql.to_string()).or_default();
                *runs += 1;
                *total += i64::from(steps);
                if sql.starts_with("DELETE FROM harness_runner_tool_call") {
                    cost.prune.push((sql.into_owned(), steps));
                }
            }
        });
    }
}

struct AppendCost {
    time: Duration,
    callback_steps: i32,
    prune_steps: i32,
    prune_plan: Vec<String>,
}

const EXPIRY_CUTOFF: i64 = 10_000;
const NEW_CALL: &str = "measured-answer/tool-part";

fn seed_prune_candidates(conn: &rusqlite::Connection, reference: &str) -> rusqlite::Result<()> {
    let remote = Some(r#"{"remote":true}"#);
    for (key, state, changed_at, route) in [
        ("expire-local", "tombstone", 1, None),
        ("expire-unforwarded", "tombstone", 1, remote),
        ("keep-remote-1", "tombstone", 1, remote),
        ("keep-remote-2", "tombstone", 1, remote),
        ("keep-remote-3", "tombstone", 1, remote),
        ("keep-at-cutoff", "tombstone", EXPIRY_CUTOFF, None),
        (NEW_CALL, "done", 1, None),
    ] {
        conn.execute(
            "INSERT INTO harness_runner_tool_call
             (session_ref,call_key,tool_call_id,incarnation,provider,tool,schema_pin,args_digest,
              scope,deadline_at,state,provider_key,dispatches,changed_at,tool_route,outcome)
             VALUES (?1,?2,?2,'i','p','read','s','a','{}',1,?3,?2,1,?4,?5,?6)",
            params![
                reference,
                key,
                state,
                changed_at,
                route,
                (state == "done").then_some(r#"{"outcome":"completed"}"#),
            ],
        )?;
        if key.starts_with("keep-remote-") {
            conn.execute(
                "INSERT INTO harness_runner_call_dispatch VALUES (?1,?2,'provider','pin')",
                params![reference, key],
            )?;
        }
    }
    Ok(())
}

fn assert_prune_result(conn: &rusqlite::Connection, reference: &str) -> rusqlite::Result<()> {
    let mut query = conn.prepare(
        "SELECT call_key, state, outcome FROM harness_runner_tool_call
         WHERE session_ref=?1 AND (call_key NOT LIKE 'old-%') ORDER BY call_key",
    )?;
    let kept: Vec<(String, String, Option<String>)> = query
        .query_map([reference], |row| {
            Ok((row.get(0)?, row.get(1)?, row.get(2)?))
        })?
        .collect::<rusqlite::Result<_>>()?;
    assert_eq!(
        kept,
        [
            "keep-at-cutoff",
            "keep-remote-1",
            "keep-remote-2",
            "keep-remote-3",
            NEW_CALL,
        ]
        .map(|key| (key.to_owned(), "tombstone".to_owned(), None)),
    );
    Ok(())
}

async fn append_cost(messages: i64, old_runs: i64) -> AppendCost {
    let f = stand_in::fixture();
    f.clock.store(
        TOMBSTONE_KEPT_MS + u64::try_from(EXPIRY_CUTOFF).unwrap(),
        Ordering::SeqCst,
    );
    let owner = stand_in::owner();
    let reference = owner.session_ref().unwrap();
    let sent = f
        .call(
            &owner,
            "session.send",
            json!({"prompt":"seed", "send_id":"seed"}),
        )
        .await
        .unwrap();
    let run_id = sent["run_id"].as_str().unwrap();
    f.handover_finished(&reference).await;
    f.observe(&reference).await;
    let mut session = f.runner.session(&reference).unwrap().unwrap();
    session.head = true;
    let parent = format!("seed-{messages:06}");
    f.runner
        .store
        .write(&reference, |tx| tx.put_session(&session, 1))
        .unwrap();
    f.store.with_conn_fenced(|tx| {
        tx.execute_batch("CREATE TEMP TABLE seed_ordinals(n INTEGER PRIMARY KEY)")?;
        tx.execute("WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<?1)
                    INSERT INTO seed_ordinals SELECT i FROM n", [messages])?;
        tx.execute("DELETE FROM harness_runner_message_index WHERE session_ref=?1", [&reference])?;
        tx.execute("DELETE FROM harness_runner_message_numbers WHERE session_ref=?1", [&reference])?;
        tx.execute("DELETE FROM harness_runner_entry WHERE session_ref=?1", [&reference])?;
        tx.execute("INSERT INTO harness_runner_message_index
                    SELECT ?1,printf('seed-%06d',n),n,1 FROM seed_ordinals WHERE n<=?2",
                    params![reference,messages])?;
        tx.execute("INSERT INTO harness_runner_message_numbers
                    SELECT ?1,n,printf('seed-%06d',n),n,n FROM seed_ordinals WHERE n<=?2",
                    params![reference,messages])?;
        tx.execute("INSERT OR IGNORE INTO harness_runner_event
                    SELECT ?1,n,0,'{}' FROM seed_ordinals WHERE n<=?2", params![reference,messages])?;
        tx.execute("INSERT INTO harness_runner_entry
                    (session_ref,lineage,ordinal,mid,written_at,role,origin,host_semantic_digest,
                     entry_digest,run_id,tag_rendered,raw_bytes)
                    SELECT ?1,?2,n,printf('seed-%06d',n),1,'user','host','seed','seed',?4,0,1
                    FROM seed_ordinals WHERE n<=?3", params![reference,session.lineage,messages,run_id])?;
        tx.execute("UPDATE harness_runner_lineage SET entry_count=?3+1,host_count=?3,
                    last_mid=printf('seed-%06d',?3),latest_attributed_run=?4,projection_through=?3+1
                    WHERE session_ref=?1 AND lineage=?2", params![reference,session.lineage,messages,run_id])?;
        tx.execute("UPDATE harness_runner_window SET row_count=?3 WHERE session_ref=?1 AND lineage=?2",
                   params![reference,session.lineage,messages])?;
        tx.execute("INSERT INTO harness_runner_mid_owner(session_ref,mid,run_id)
                    VALUES (?1,?2,?3)", params![reference,parent,run_id])?;
        tx.execute("INSERT INTO harness_runner_run(session_ref,run_id,seq,record,summary)
                    SELECT ?1,printf('old-%06d',n),n+100,'{}',json_set(summary,'$.run_id',
                           printf('old-%06d',n),'$.state','completed')
                    FROM seed_ordinals,harness_runner_run WHERE session_ref=?1 AND run_id=?2 AND n<=?3",
                    params![reference,run_id,old_runs])?;
        tx.execute("INSERT INTO harness_runner_tool_call
                    (session_ref,call_key,tool_call_id,incarnation,provider,tool,schema_pin,args_digest,
                     scope,deadline_at,state,provider_key,dispatches,changed_at)
                    SELECT ?1,printf('old-%06d',n),printf('old-%06d',n),'i','p','read','s','a',
                           '{}',1,'done',printf('old-%06d',n),1,1 FROM seed_ordinals WHERE n<=?2",
                    params![reference,old_runs])?;
        tx.execute_batch("DROP TABLE seed_ordinals")?;
        seed_prune_candidates(tx, &reference)?;
        Ok(())
    }).unwrap();
    let mid = "measured-answer";
    let batch = Batch {
        lineage: session.lineage,
        base: None,
        messages: vec![Message {
            mid: mid.into(),
            live: false,
            point_read: false,
            tag_rendered: None,
            digest: "seed".into(),
            edit: None,
            tags: Vec::new(),
            message: json!({"id":mid,"type":"assistant","parentID":parent,"time":{"created":2,"completed":3},
                "model":{"providerID":"p","id":"m"}, "finish":"tool-calls",
                "content":[{"id":"tool-part","type":"tool","name":"read","callID":"tool-call",
                    "state":{"status":"completed","input":{},"content":[{"type":"text","text":"done"}]}}]}),
        }],
        historical: false,
        steps: Vec::new(),
        refusal: None,
    };
    f.store
        .with_conn_mut(|conn| {
            conn.flush_prepared_statement_cache();
            conn.trace_v2(TraceEventCodes::SQLITE_TRACE_PROFILE, Some(trace))
        })
        .unwrap();
    MEASURE.with_borrow_mut(|probe| *probe = Some(Cost::default()));
    let ack = f
        .runner
        .batch_read_at(&reference, batch, f.runner.dispatch_mark())
        .await;
    let cost = MEASURE.with_borrow_mut(|probe| probe.take().unwrap());
    let ack = ack.unwrap();
    assert_eq!(ack.assigned.len(), 1);
    assert_eq!(
        ack.assigned[0].ordinal,
        u64::try_from(messages + 1).unwrap()
    );
    let [(prune_sql, prune_steps)] = &cost.prune[..] else {
        panic!("expected one tombstone prune, got {:?}", cost.prune);
    };
    let prune_plan = f
        .store
        .with_read(|conn| {
            assert_prune_result(conn, &reference)?;
            conn.prepare(&format!("EXPLAIN QUERY PLAN {prune_sql}"))?
                .query_map(params![reference, EXPIRY_CUTOFF], |row| row.get(3))?
                .collect()
        })
        .unwrap();
    AppendCost {
        time: cost.elapsed,
        callback_steps: cost.vm_steps,
        prune_steps: *prune_steps,
        prune_plan,
    }
}

#[tokio::test]
async fn opencode2_window_writer_cost_does_not_grow_with_history() {
    let small = append_cost(1_000, 30).await;
    let large = append_cost(150_000, 3_000).await;
    for (indexed, cost) in [(1_000, &small), (150_000, &large)] {
        eprintln!(
            "{indexed} indexed messages: {:?} callback, {} VM steps ({} for pruning), {:?}",
            cost.time, cost.callback_steps, cost.prune_steps, cost.prune_plan,
        );
    }
    // Both stores have the same five expired candidates, three of them protected.
    // Count SQLite instructions to catch scans that walk many rows of one index range.
    assert_eq!(small.prune_steps, large.prune_steps, "prune read old calls");
    assert_eq!(small.callback_steps, large.callback_steps);
    assert!(large.prune_plan.iter().any(|line| {
        line.contains("harness_runner_tool_call_prune")
            && line.contains("session_ref=? AND changed_at<?")
    }));
}
