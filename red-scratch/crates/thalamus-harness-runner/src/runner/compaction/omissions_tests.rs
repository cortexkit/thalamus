//! When OpenCode 2's cut replies are decided under the provider's omitted-parts
//! declaration, measured against the notices that carry them.

use std::sync::atomic::Ordering;

use cortexkit_role_compaction::COMPACTION_OMITTED_PARTS_PROVIDES;
use serde_json::{json, Value};

use super::rig::{mid, surface, Rig, Shape};
use crate::runner::RunRecord;

/// A reply whose stream reset after its first `bash` call had run, while the second
/// call's input was still streaming: OpenCode 2.4.3 stores the failure on the row and
/// fails the call that never ran with the same error.
fn failed_reply(n: usize, at: u64) -> Value {
    let reset = json!({"type": "provider.transport", "message": "Connection reset by peer"});
    json!({"id": mid(n), "type": "assistant", "finish": "error", "error": reset,
    "time": {"created": at, "completed": at + 3},
    "content": [
        {"type": "reasoning", "text": "Checking the example first."},
        {"type": "tool", "id": "call_ran", "name": "bash",
            "time": {"created": at, "ran": at + 1, "completed": at + 2},
            "state": {"status": "completed",
                "input": {"command": "printf ran", "description": "Print a marker"},
                "content": [{"type": "text", "text": "ran"}]}},
        {"type": "tool", "id": "call_unrun", "name": "bash",
            "time": {"created": at + 2, "completed": at + 3},
            "state": {"status": "error", "error": reset, "input": {}}},
    ]})
}

fn part<'a>(entry: &'a Value, call_id: &str) -> &'a Value {
    entry["parts"]
        .as_array()
        .unwrap()
        .iter()
        .find(|part| part["call_id"] == call_id)
        .unwrap_or_else(|| panic!("no part for {call_id}: {entry}"))
}

/// The first notice entry that carried message `mid`.
fn first_noticed(rig: &Rig, mid: &str) -> Value {
    rig.mc
        .calls_to("compaction.notice")
        .into_iter()
        .filter_map(|notice| notice["params"]["entries"].as_array().cloned())
        .flatten()
        .find(|entry| entry["mid"] == mid)
        .unwrap_or_else(|| panic!("no notice carried {mid}"))
}

fn tags(entry: &Value) -> Vec<u64> {
    entry["parts"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|part| part["tag"].as_u64())
        .collect()
}

#[tokio::test]
async fn a_failed_newest_reply_is_handed_over_with_its_unrun_call_omitted() {
    let mut rig = Rig::new(Shape::Opencode2, Shape::Opencode2.prompt(0, 1_000)).await;
    rig.mc.unrecorded.store(false, Ordering::Relaxed);
    rig.mc
        .provides
        .lock()
        .unwrap()
        .push(COMPACTION_OMITTED_PARTS_PROVIDES.into());
    let (system, tools) = surface();
    rig.set_up(&system, &tools).await;
    assert!(rig.compaction().sessions.has_omitted_declaration(&rig.key));

    // The failed reply is the session's newest row, and the run that wrote it is still
    // active: OpenCode goes on with the turn in a new message because a call had run.
    rig.push(failed_reply(1, 2_000));
    rig.index_in_run("run_cut");
    let lineage = rig.runner.session(&rig.key).unwrap().unwrap().lineage;
    rig.runner
        .store
        .write(&rig.key, |tx| {
            let mut run = tx
                .run_summaries::<RunRecord>()?
                .into_iter()
                .next()
                .expect("the rig's first send started a run");
            run.run_id = "run_cut".into();
            run.lineage = lineage;
            run.state = "active".into();
            run.ended_at = None;
            run.calls.clear();
            run.steers.clear();
            tx.put_run_state("run_cut", &run)
        })
        .unwrap();
    rig.step(&system, &tools).await;
    rig.runner.compaction_notify(&rig.key).await.unwrap();

    let failed = first_noticed(&rig, &mid(1));
    let unrun = part(&failed, "call_unrun");
    assert_eq!(unrun["omitted"], true, "{failed}");
    assert!(unrun.get("tag").is_none(), "{failed}");
    let ran = part(&failed, "call_ran")["tag"].as_u64().unwrap();
    assert_eq!(tags(&failed).last(), Some(&ran), "{failed}");

    // The continuation takes the next number: the unrun call never held one.
    rig.push(Shape::Opencode2.step(2, 3_000).remove(0));
    rig.step(&system, &tools).await;
    rig.runner.compaction_notify(&rig.key).await.unwrap();
    let continued = first_noticed(&rig, &mid(2));
    assert_eq!(tags(&continued).first(), Some(&(ran + 1)), "{continued}");
    let page = Box::pin(rig.runner.dispatch(
        &rig.provider,
        br#"{"method":"session.entries","params":{"select":{"by":"after"},"detail":"full"}}"#,
    ))
    .await
    .unwrap();
    let page: Value = serde_json::from_str(&page).unwrap();
    let entry = page["entries"]
        .as_array()
        .unwrap()
        .iter()
        .find(|entry| entry["mid"] == mid(1))
        .unwrap_or_else(|| panic!("{page}"));
    let unrun = part(entry, "call_unrun");
    assert_eq!(unrun["omitted"], true, "{page}");
    assert!(unrun.get("tag").is_none(), "{page}");
}

/// A rig whose provider declares omitted parts, set up with one prompt (number 1).
async fn declared() -> (Rig, String, String) {
    let mut rig = Rig::new(Shape::Opencode2, Shape::Opencode2.prompt(0, 1_000)).await;
    rig.mc.unrecorded.store(false, Ordering::Relaxed);
    rig.mc
        .provides
        .lock()
        .unwrap()
        .push(COMPACTION_OMITTED_PARTS_PROVIDES.into());
    let (system, tools) = surface();
    rig.set_up(&system, &tools).await;
    assert!(rig.compaction().sessions.has_omitted_declaration(&rig.key));
    (rig, system, tools)
}

#[tokio::test]
async fn messages_a_restart_left_behind_take_no_numbers() {
    let (mut rig, system, tools) = declared().await;
    rig.runner.set_resume_after_restart(true);
    // The reply the server's replacement cut off, with text that a cut reply would
    // otherwise keep; the module's resume marker; then the resumed step's reply.
    let cut = json!({"id": mid(1), "type": "assistant", "time": {"created": 2_000},
    "content": [
        {"type": "text", "text": "Checking the example."},
        {"type": "tool", "id": "call_unrun", "name": "bash", "time": {"created": 2_001},
            "state": {"status": "error", "input": {},
                "error": {"type": "aborted", "message": "Tool execution interrupted"}}},
    ]});
    let marker = json!({"id": mid(2), "type": "user", "time": {"created": 3_000},
        "text": "[Thalamus resumes the interrupted turn]"});
    rig.push(cut);
    rig.push(marker);
    rig.push(Shape::Opencode2.step(3, 4_000).remove(0));
    rig.rewrite(|session| {
        session.excluded_message_ids.insert(mid(1));
        session.excluded_message_ids.insert(mid(2));
    });
    rig.step(&system, &tools).await;
    rig.runner.compaction_notify(&rig.key).await.unwrap();

    for left in [mid(1), mid(2)] {
        let entry = first_noticed(&rig, &left);
        let parts = entry["parts"].as_array().unwrap();
        assert!(!parts.is_empty(), "{entry}");
        assert!(
            parts
                .iter()
                .all(|part| part["omitted"] == true && part.get("tag").is_none()),
            "{entry}"
        );
    }
    // The resumed reply's first part takes the number after the prompt's.
    let resumed = first_noticed(&rig, &mid(3));
    assert_eq!(tags(&resumed).first(), Some(&2), "{resumed}");
}

#[tokio::test]
async fn a_pi_reply_a_restart_left_behind_takes_no_numbers() {
    let mut rig = Rig::new(Shape::Pi, Shape::Pi.prompt(0, 1_000)).await;
    rig.runner.set_resume_after_restart(true);
    rig.mc.unrecorded.store(false, Ordering::Relaxed);
    rig.mc
        .provides
        .lock()
        .unwrap()
        .push(COMPACTION_OMITTED_PARTS_PROVIDES.into());
    let (system, tools) = surface();
    rig.set_up(&system, &tools).await;
    assert!(rig.compaction().sessions.has_omitted_declaration(&rig.key));
    // The reply the restart cut off, which Pi stores as aborted; the extension's resume
    // marker, a custom message with no content; then the resumed step.
    rig.push(super::rig::pi_row(
        1,
        2_000,
        json!({"role": "assistant", "stopReason": "aborted", "timestamp": 2_000,
            "content": [{"type": "text", "text": "Checking the example."}],
            "usage": {"input": 10, "output": 3, "cacheRead": 0, "cacheWrite": 0}}),
    ));
    rig.push(
        json!({"type": "custom_message", "id": mid(2), "parentId": mid(1),
        "timestamp": "2026-11-05T00:00:03.000Z", "customType": "thalamus_resume",
        "content": "", "display": false}),
    );
    rig.push(Shape::Pi.step(3, 4_000).remove(0));
    rig.rewrite(|session| {
        session.excluded_message_ids.insert(mid(1));
        session.excluded_message_ids.insert(mid(2));
    });
    rig.step(&system, &tools).await;
    rig.runner.compaction_notify(&rig.key).await.unwrap();
    let notices = rig.mc.calls_to("compaction.notice");
    let entries: Vec<Value> = notices
        .iter()
        .filter_map(|notice| notice["params"]["entries"].as_array().cloned())
        .flatten()
        .collect();
    let numbered: Vec<_> = entries
        .iter()
        .filter(|entry| entry["mid"] == mid(1) || entry["mid"] == mid(2))
        .filter(|entry| !tags(entry).is_empty())
        .collect();
    assert!(numbered.is_empty(), "{numbered:?}");
    let aborted = first_noticed(&rig, &mid(1));
    assert_eq!(aborted["parts"][0]["omitted"], true, "{aborted}");
    let resumed = first_noticed(&rig, &mid(3));
    assert_eq!(tags(&resumed).first(), Some(&2), "{resumed}");
}
