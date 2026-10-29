//! Transcript-body counters of compaction over 20,000 stored entries, printed for the
//! storage report: a warm model step, a step after one appended entry, the first step
//! after a restart, and recovery with and without a crash cut. The bounds these
//! numbers must keep are asserted on smaller lineages in `tests_compaction_cost.rs`;
//! this test asserts only each operation's real result, so the same file also runs
//! against an older runner for the before column.
use super::super::store::entries::{take_visits, EntryInput, SourceCheckpoint};
use super::compaction_tests::hosted;
use super::*;
use crate::compaction::service::StepOutcome;

const ROWS: usize = 20_000;

fn seed(f: &Fixture, count: usize) {
    let key = owner().session_ref().unwrap();
    let session = f.runner.session(&key).unwrap().unwrap();
    f.runner
        .store
        .write(&key, |tx| {
            let start = tx.entry_catalog(&session.lineage)?.entry_count as usize;
            let mut rows = Vec::with_capacity(100);
            for ordinal in start..count {
                let mid = format!("seed-{ordinal}");
                let text = "x".repeat(match ordinal % 100 {
                    0..=59 => 512,
                    60..=89 => 4096,
                    90..=98 => 32768,
                    _ => 600_000,
                });
                let raw = json!({"info":{"id":mid,"role":"assistant","time":{"created":ordinal,"completed":ordinal},"finish":"stop","providerID":"anthropic","modelID":"claude-opus-5","tokens":{"input":ordinal % 7,"output":1,"reasoning":0,"cache":{"read":0,"write":0}}},"parts":[{"id":format!("part-{ordinal}"),"type":"text","text":text}]}).to_string();
                rows.push((ordinal, mid, raw));
                if rows.len() < 100 && ordinal + 1 < count { continue; }
                let inputs: Vec<_> = rows.iter().map(|(ordinal, mid, raw)| EntryInput {
                        mid,
                        raw,
                        written_at: *ordinal as u64,
                        role: "assistant",
                        parent_mid: None,
                        origin: "host",
                        host_semantic_digest: "seed",
                        entry_digest: "seed",
                        run_id: None,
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
            assert_eq!(tx.entry_catalog(&session.lineage)?.entry_count as usize, count);
            Ok(())
        })
        .unwrap();
}

fn sent(outcome: StepOutcome) -> usize {
    let StepOutcome::Send(rendered) = outcome else {
        panic!("step refused: {outcome:?}")
    };
    rendered.edits.len()
}

async fn last_seed_is_numbered(h: &super::compaction_tests::Hosted) {
    let page =
        h.f.call(
            &owner(),
            "session.read",
            json!({"from_ordinal":ROWS-1,"limit":1,"max_bytes":4_000_000}),
        )
        .await
        .unwrap();
    assert_eq!(page["messages"][0]["mid"], format!("seed-{}", ROWS - 1));
    let tag = page["messages"][0]["tags"][0]["tag"].as_str().unwrap();
    assert!(
        tag.trim_matches('§').parse::<usize>().unwrap() >= ROWS,
        "{tag}"
    );
}

#[tokio::test]
async fn compaction_costs_at_20000() {
    let mut h = hosted();
    h.admit().await;
    h.read().await;
    seed(&h.f, ROWS);
    let key = h.session_ref();
    h.f.observe(&key).await;
    h.compaction().limits(&key, Some(1_000_000_000), Some(4096));
    take_visits();
    h.f.observe(&key).await;
    eprintln!("COMPACTION_COST observe_noop {:?}", take_visits());
    sent(h.step().await);
    eprintln!("COMPACTION_COST step_first {:?}", take_visits());
    last_seed_is_numbered(&h).await;
    take_visits();
    sent(h.step().await);
    eprintln!("COMPACTION_COST step_warm {:?}", take_visits());
    last_seed_is_numbered(&h).await;
    h.f.host.push_raw(&json!({"info":{"id":"cost-new","role":"assistant","time":{"created":30001,"completed":30001},"finish":"stop"},"parts":[{"id":"cost-new-part","type":"text","text":"new entry"}]}).to_string());
    h.f.observe(&key).await;
    eprintln!("COMPACTION_COST observe_append {:?}", take_visits());
    sent(h.step().await);
    eprintln!("COMPACTION_COST step_after_append {:?}", take_visits());
    last_seed_is_numbered(&h).await;
    forget_hosts(&h.f.host);
    h.restart();
    take_visits();
    h.f.runner.recover().await.unwrap();
    eprintln!("COMPACTION_COST recover_without_cut {:?}", take_visits());
    sent(h.step().await);
    eprintln!("COMPACTION_COST step_after_restart {:?}", take_visits());
    last_seed_is_numbered(&h).await;
    // A never-dispatched call only exists inside a run that is still active: the
    // model wrote the call, then the module crashed before dispatching it. That run
    // keeps the session out of quiescent parking, so startup recovery cuts eagerly.
    h.f.call(&owner(), "session.send", send("cut-run", "cut-run"))
        .await
        .unwrap();
    let parent = h.f.host.session(|s| {
        serde_json::from_str::<Value>(s.rows.last().unwrap()).unwrap()["info"]["id"].clone()
    });
    h.f.host.push_raw(&json!({"info":{"id":"msg_cut","role":"assistant","parentID":parent,"finish":"tool-calls","time":{"created":30003,"completed":30004}},"parts":[{"id":"prt_cut","type":"tool","callID":"never_dispatched","tool":"read","state":{"status":"pending","input":{}}}]}).to_string());
    let before = h.read().await["lineage_id"].clone();
    forget_hosts(&h.f.host);
    h.restart();
    take_visits();
    h.f.runner.recover().await.unwrap();
    eprintln!("COMPACTION_COST recover_with_cut {:?}", take_visits());
    let after = h.read().await;
    assert_ne!(after["lineage_id"], before);
    let session = h.f.runner.session(&key).unwrap().unwrap();
    let catalog =
        h.f.runner
            .store
            .read(&key, |tx| tx.entry_catalog(&session.lineage))
            .unwrap();
    // The seeds, the appended entry and the active run's prompt survive the cut.
    assert_eq!(
        catalog.entry_count as usize,
        ROWS + 2,
        "the cut kept every other entry"
    );
    assert_ne!(catalog.last_mid.as_deref(), Some("msg_cut"));
}
