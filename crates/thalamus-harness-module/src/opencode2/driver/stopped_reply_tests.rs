//! What the driver does with a reply that OpenCode wrote as aborted, or that a server which
//! is gone left unfinished, when a person had stopped its run.
use super::*;
use crate::runner::stand_in::{fixture, owner, Fixture};
use crate::runner::tests::send;
use crate::session_events::{Publisher, STEP_FINISHED};
use serde_json::json;

async fn active() -> (Fixture, String, String) {
    let f = fixture();
    let key = owner().session_ref().unwrap();
    let sent = f.call(&owner(), "session.send", send("hello", "a")).await;
    let run = sent.unwrap()["run_id"].as_str().unwrap().to_owned();
    f.handover_finished(&key).await;
    f.observe(&key).await;
    (f, key, run)
}

fn reply(id: &str, created: u64) -> Value {
    json!({"id": id, "type": "assistant", "finish": "tool-calls",
        "time": {"created": created, "completed": created + 10},
        "model": {"providerID": "anthropic", "id": "claude-opus-4-5"},
        "tokens": {"input": 12, "output": 30}, "content": [{"type": "text", "text": "Some words"}]})
}

fn aborted(id: &str, created: u64) -> Value {
    let mut row = reply(id, created);
    row["finish"] = json!("error");
    row["error"] = json!({"type": "aborted", "message": "Step interrupted"});
    row["tokens"] = json!({"input": 0, "output": 0});
    row
}

fn unfinished(id: &str, created: u64) -> Value {
    let mut row = reply(id, created);
    row["time"].as_object_mut().unwrap().remove("completed");
    row.as_object_mut().unwrap().remove("finish");
    row
}

async fn take_in(f: &Fixture, key: &str, rows: Vec<Value>, launched: Option<u64>) -> Stored {
    let line = f.runner.session(key).unwrap().unwrap().lineage;
    let mark = f.runner.dispatch_mark();
    ingest(&f.runner, key, &line, rows, mark, launched, |_, _| Ok(()))
        .await
        .unwrap()
}

/// One read holds the turn's finished step, the stopped reply and the next prompt. The run
/// ends only once the stopped step is counted, so its end reports the whole spend.
#[tokio::test]
async fn a_stopped_reply_is_left_out_and_counted_before_its_run_ends() {
    let (f, key, run) = active().await;
    let publisher = Publisher::open(f.store.clone(), &crate::health::Health::default()).unwrap();
    f.runner.set_step_publisher(publisher.clone());
    f.runner.request_stop_for_test(&key, &run);
    // The host's own word about its turn, which ends the run once the runner looks.
    *f.host.failed_turn.lock().unwrap() = Some(json!({"type": "aborted"}));
    f.host.stop_turn(&f.host.only());
    let next = json!({"id": "m_next", "type": "user", "time": {"created": 5_000}, "text": "Next."});
    let rows = vec![reply("m_whole", 3_000), aborted("m_half", 4_000), next];
    let stored = take_in(&f, &key, rows, None).await;
    assert!(stored.wrote);
    let replies: Vec<&Value> = stored.replies.iter().map(|row| &row["id"]).collect();
    assert_eq!(replies, ["m_whole"], "a stopped reply settles nothing");
    assert!(f.runner.message_stored(&key, "m_next").unwrap());
    assert!(!f.runner.message_stored(&key, "m_half").unwrap());
    assert!(f
        .runner
        .excluded_host_messages(&key)
        .unwrap()
        .contains("m_half"));
    let status = f
        .call(&owner(), "run.status", json!({"run_id": run}))
        .await
        .unwrap();
    assert_eq!(status["state"], "cancelled", "{status}");
    assert_eq!(status["usage"]["steps"], 1, "{status}");
    assert_eq!(status["usage"]["stopped_steps"], 1, "{status}");
    let notices = publisher.pending_for_test(0).await;
    let names: Vec<&str> = notices.iter().map(|n| n.event_name.as_str()).collect();
    assert_eq!(names, [STEP_FINISHED, STEP_FINISHED, "turn_ended"]);
}

/// A reply left out of a read doesn't end its turn, also when the reply before it had: a
/// prompt after it that no send names joins the stopped run while that run is still open.
/// It stays so because a run can go on after a left-out reply, as after a restart, and
/// because it concerns only prompts typed in the host's own app: a send names its own run.
#[tokio::test]
async fn a_prompt_no_send_names_joins_the_stopped_run_after_a_left_out_reply() {
    let (f, key, run) = active().await;
    let mut session = f.runner.session(&key).unwrap().unwrap();
    session.head = true;
    session.hosted_since = None;
    f.runner
        .store
        .write(&key, |tx| tx.put_session(&session, 1))
        .unwrap();
    f.runner.request_stop_for_test(&key, &run);
    let mut ended = reply("m_whole", 3_000);
    ended["finish"] = json!("stop");
    let typed =
        json!({"id": "m_typed", "type": "user", "time": {"created": 5_000}, "text": "Next."});
    let rows = vec![
        ended,
        aborted("m_half", 4_000),
        typed,
        reply("m_answer", 6_000),
    ];
    take_in(&f, &key, rows, None).await;
    assert!(!f.runner.message_stored(&key, "m_half").unwrap());
    let runs = f.runner.entry_runs(&key);
    for mid in ["m_whole", "m_typed", "m_answer"] {
        let (_, owner) = runs.iter().find(|(stored, _)| stored == mid).unwrap();
        assert_eq!(owner.as_deref(), Some(run.as_str()), "{mid}");
    }
}

/// Left unfinished by a server that is gone, the stopped reply is left out as well. The
/// current server is still writing its own, and that one waits.
#[tokio::test]
async fn an_unfinished_reply_is_left_out_only_once_its_server_is_gone() {
    for (launched, left_out) in [(Some(9_000), true), (Some(1_000), false)] {
        let (f, key, run) = active().await;
        f.runner.request_stop_for_test(&key, &run);
        let stored = take_in(&f, &key, vec![unfinished("m_half", 4_000)], launched).await;
        assert!(!f.runner.message_stored(&key, "m_half").unwrap());
        let listed = f.runner.excluded_host_messages(&key).unwrap();
        assert_eq!(listed.contains("m_half"), left_out);
        assert_eq!(stored.stopped_at.is_none(), left_out);
        assert!(stored.abandoned.is_empty());
    }
}

/// A reply that nobody stopped is stored as before, whatever cut it.
#[tokio::test]
async fn a_reply_no_stop_cut_is_stored() {
    let (f, key, _) = active().await;
    take_in(&f, &key, vec![aborted("m_cut", 4_000)], None).await;
    assert!(f.runner.message_stored(&key, "m_cut").unwrap());
    assert!(f.runner.excluded_host_messages(&key).unwrap().is_empty());
}

/// OpenCode's own export of a session, handed on without what the session leaves out.
#[test]
fn an_export_leaves_out_what_the_session_leaves_out() {
    let export = br#"{"info":{"id":"ses_1","z":1,"a":2},"messages":[{"id":"m_1","text":"One."},{"id":"m_half"},{"type":"idle"}]}"#;
    let left_out = ["m_half".to_owned()].into();
    let handed = crate::opencode2::without_messages(export, &left_out).unwrap();
    assert_eq!(
        String::from_utf8(handed).unwrap(),
        r#"{"info":{"id":"ses_1","z":1,"a":2},"messages":[{"id":"m_1","text":"One."},{"type":"idle"}]}"#
    );
}
