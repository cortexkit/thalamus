//! The window a compaction provider reads, in a chat with the unfinished reply of a stopped
//! run (`SessionRecord::stopped_message_ids`): the reply has no place in it, while a reply
//! that a restart cut keeps the ordinal it always had.
use super::rig::{mid, surface, Rig, Shape};
use crate::bridge::shim_v4::Message;
use crate::runner::store::transcript::digest;
use crate::runner::test_providers::transcript_changes;
use crate::runner::StoppedReply;
use crate::runner_snapshot;
use cortexkit_role_compaction::read::Entry;
use serde_json::{json, Value};

/// OpenCode's row of a reply that was cut, by a stop or by a restart.
fn cut(rig: &Rig, text: &str) -> Value {
    json!({"id": mid(rig.next()), "type": "assistant", "finish": "error",
        "error": {"type": "aborted", "message": "Step interrupted"},
        "time": {"created": rig.at_ms + 1, "completed": rig.at_ms + 2},
        "content": [{"type": "text", "text": text}]})
}

/// Each entry of the session: its ordinal, its message and the numbers of its parts.
async fn numbers(rig: &Rig) -> Vec<(u64, String, Vec<Option<u64>>)> {
    let session = rig.runner.session(&rig.key).unwrap().unwrap();
    let (_, entries, _) = rig
        .runner
        .whole_transcript(&rig.key, &session)
        .await
        .unwrap();
    let of = |entry: Entry| {
        let tags = entry.parts.iter().map(|part| part.tag).collect();
        (entry.ordinal, entry.mid, tags)
    };
    entries.into_iter().map(of).collect()
}

/// Leave `row`, which the host already lists, out of the chat as the stopped reply it is.
async fn drop_stopped(rig: &Rig, row: &Value) {
    let lineage = rig.runner.session(&rig.key).unwrap().unwrap().lineage;
    let id = row["id"].as_str().unwrap().to_owned();
    let reply = StoppedReply {
        lineage: &lineage,
        message: Message {
            mid: id.clone(),
            live: false,
            point_read: false,
            tag_rendered: None,
            digest: digest(row),
            edit: None,
            tags: Vec::new(),
            message: row.clone(),
        },
        facts: None,
        run: None,
        ids: vec![id],
    };
    let mark = rig.runner.dispatch_mark();
    assert!(rig
        .runner
        .drop_stopped_reply(&rig.key, reply, mark)
        .await
        .unwrap());
}

fn run_of_the_send(rig: &Rig) -> String {
    let read = rig.runner.store.read(&rig.key, |tx| {
        tx.tx.query_row(
            "SELECT run_id FROM harness_runner_run WHERE session_ref=?1",
            [&rig.key],
            |row| row.get(0),
        )
    });
    read.expect("the rig's send started a run")
}

/// A chat with one reply that a restart cut and, after it, one that a stop cut. Answers the
/// rig, both ids, and the numbers the window had while it still listed the stopped reply.
async fn chat() -> (Rig, String, String, Vec<(u64, String, Vec<Option<u64>>)>) {
    let (system, tools) = surface();
    let shape = Shape::Opencode2;
    let mut rig = Rig::new(shape, shape.turns(0, 3, 2, 1_000)).await;
    rig.mc
        .unrecorded
        .store(false, std::sync::atomic::Ordering::Relaxed);
    let run = run_of_the_send(&rig);
    rig.index_in_run(&run);
    // The rig gave the chat another history line after the send, and a run stands on one.
    let line = rig.runner.session(&rig.key).unwrap().unwrap().lineage;
    let moved = rig.runner.store.write(&rig.key, |tx| {
        let mut record: crate::runner::RunRecord = tx.run_state(&run)?.expect("just read");
        record.lineage = line;
        tx.put_run_state(&run, &record)
    });
    moved.unwrap();
    rig.set_up(&system, &tools).await;
    rig.step(&system, &tools).await;
    let leftover = cut(&rig, "A restart cut this.");
    let left = leftover["id"].as_str().unwrap().to_owned();
    rig.push(leftover);
    rig.leave_behind([left.clone()]);
    rig.reply();
    rig.prompt();
    rig.index_in_run(&run);
    rig.step(&system, &tools).await;
    rig.runner.request_stop_for_test(&rig.key, &run);
    let stopped = cut(&rig, "A person stopped this.");
    let gone = stopped["id"].as_str().unwrap().to_owned();
    rig.push(stopped.clone());
    // The harness wrote the reply, and the provider reads before the runner has looked.
    let early = numbers(&rig).await;
    drop_stopped(&rig, &stopped).await;
    (rig, left, gone, early)
}

/// The stopped reply takes neither an ordinal nor a number: the next message gets both. What
/// was numbered before it, a restart's leftover included, stays as it was. A provider that
/// read the reply too early hears that the history changed at its place.
#[tokio::test]
async fn a_stopped_reply_has_no_place_in_the_window() {
    let (rig, left, gone, early) = chat().await;
    let (at, last, _) = early.last().unwrap();
    assert_eq!(*last, gone, "read before the runner knew of it");
    assert!(early.iter().any(|(_, mid, _)| *mid == left));
    assert_eq!(numbers(&rig).await, early[..early.len() - 1]);
    rig.runner.compaction_notify(&rig.key).await.unwrap();
    let changes = transcript_changes(&rig.mc);
    assert_eq!(
        changes,
        [json!({"event": "transcript_changed", "from_ordinal": at})]
    );

    rig.prompt();
    let next = mid(rig.next() - 1);
    rig.index();
    let after = numbers(&rig).await;
    let (ordinal, mid, tags) = after.last().unwrap();
    assert_eq!((ordinal, mid), (at, &next));
    let newest = early[..early.len() - 1]
        .iter()
        .flat_map(|(_, _, tags)| tags.iter().flatten())
        .max()
        .unwrap();
    assert_eq!(tags.iter().flatten().next(), Some(&(newest + 1)));
    // The index places the next message where the window does.
    let session = rig.runner.session(&rig.key).unwrap().unwrap();
    let line = rig.runner.whole_line(&rig.key, &session).await.unwrap();
    let placed = rig
        .runner
        .indexed_ordinal(&rig.key, &session, &line, &next)
        .unwrap();
    assert_eq!(placed, Some(*at));
}

/// Moved to another computer, the chat keeps every ordinal and number, also those that a
/// restart's leftover has. So does one that a version before the member wrote.
#[tokio::test]
async fn a_moved_chat_keeps_its_numbers() {
    for older in [false, true] {
        let (rig, left, gone, _) = chat().await;
        if older {
            rig.rewrite(|session| {
                session.stopped_message_ids.clear();
                session.excluded_message_ids.remove(&gone);
            });
        }
        rig.prompt();
        rig.index();
        let before = numbers(&rig).await;
        assert!(before.iter().any(|(_, mid, _)| *mid == left));
        assert_eq!(before.iter().any(|(_, mid, _)| *mid == gone), older);

        let snapshot = rig
            .runner
            .store
            .write(&rig.key, |tx| {
                let mut run: crate::runner::RunRecord =
                    tx.live_runs()?.pop().expect("the stopped run hasn't ended");
                run.state = "cancelled".into();
                run.ended_at = Some(1);
                tx.put_run(&run.run_id.clone(), &run)?;
                // The rig's send never reaches a host and so stays open. A chat with an open
                // send can't be moved, so it is settled here.
                tx.tx.execute(
                    "UPDATE harness_runner_send SET record=json_set(record,'$.state','accepted',
                        '$.delivered',json('{\"as\":\"unknown\"}')) WHERE session_ref=?1",
                    [&rig.key],
                )?;
                Ok(runner_snapshot::snapshot(tx.tx, &rig.key).unwrap())
            })
            .unwrap();
        let rows = rig.host.rows.lock().unwrap().clone();
        let mut there = Rig::new(Shape::Opencode2, rows).await;
        assert_eq!(there.key, rig.key);
        there
            .runner
            .store
            .write(&there.key, |tx| {
                runner_snapshot::reopen(tx.tx, &snapshot).unwrap();
                Ok(())
            })
            .unwrap();
        there.restart();
        assert_eq!(numbers(&there).await, before, "older: {older}");
        let listed = there.runner.excluded_host_messages(&there.key).unwrap();
        assert_eq!(listed.contains(&gone), !older);
    }
}
