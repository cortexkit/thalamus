//! A moved session's history taken in from its rows file
//! (`crate::opencode2::driver::moved`): the intake holds one batch, however long the file.
use crate::opencode2::driver::moved::{take_lines, BATCH};
use crate::runner::tests::output_references::{key, opencode2_setup};
use serde_json::json;

async fn store_unfinished_reply(
    launched_at_ms: Option<u64>,
    created: Option<u64>,
    abandoned: bool,
) {
    let (_f, runner, session) = opencode2_setup().await;
    let mut reply = json!({"id": "msg_unfinished", "type": "assistant",
        "content": [{"type": "text", "text": "partial reply"}], "time": {}});
    if let Some(created) = created {
        reply["time"]["created"] = json!(created);
    }
    let later = json!({"id": "msg_later", "type": "user", "text": "new prompt",
        "time": {"created": 2000}});
    let finished = json!({"id": "msg_finished", "type": "assistant", "finish": "stop",
        "time": {"created": 2001, "completed": 2002},
        "content": [{"type": "text", "text": "new answer"}]});
    let stored = crate::opencode2::driver::store_rows(
        &runner,
        &key(),
        &session.lineage,
        vec![reply, later, finished.clone()],
        runner.dispatch_mark(),
        &|_, _| Ok(()),
        None,
        false,
        launched_at_ms,
    )
    .await
    .unwrap();
    assert_eq!(stored.wrote, abandoned);
    assert_eq!(
        stored.stopped_at.as_deref(),
        (!abandoned).then_some("msg_unfinished")
    );
    assert_eq!(
        stored.replies,
        if abandoned {
            vec![finished]
        } else {
            Vec::new()
        }
    );
    for mid in ["msg_unfinished", "msg_later", "msg_finished"] {
        assert_eq!(
            runner.message_stored(&key(), mid).unwrap(),
            abandoned,
            "{mid}"
        );
    }
    if abandoned {
        let ordinal = |mid: &str| {
            runner
                .store
                .snapshot(&key(), |tx| tx.entry_ordinal(&session.lineage, mid))
                .unwrap()
                .unwrap()
        };
        assert_eq!(ordinal("msg_later"), ordinal("msg_unfinished") + 1);
        assert_eq!(ordinal("msg_finished"), ordinal("msg_later") + 1);
    }
}

#[tokio::test]
async fn store_rows_takes_an_abandoned_reply_and_the_newer_rows() {
    store_unfinished_reply(Some(1000), Some(999), true).await;
}

#[tokio::test]
async fn store_rows_waits_for_a_reply_from_the_current_server() {
    for created in [Some(1000), Some(1001), None] {
        store_unfinished_reply(Some(1000), created, false).await;
    }
}

#[tokio::test]
async fn store_rows_waits_without_a_server_launch_time() {
    store_unfinished_reply(None, Some(999), false).await;
}

/// `count` small messages of a moved history, oldest first, as the server's API serves
/// them: prompts and finished replies taking turns.
fn rows_file(path: &std::path::Path, prefix: &str, count: usize) -> String {
    use std::io::Write;
    let mut out = std::io::BufWriter::new(std::fs::File::create(path).unwrap());
    let mut last = String::new();
    for n in 0..count {
        let id = format!("msg_{prefix}_{n:06}");
        let created = 10_000 + n as u64;
        let row = if n % 2 == 0 {
            json!({"id": id, "type": "user", "time": {"created": created}, "text": format!("prompt {n}")})
        } else {
            json!({"id": id, "type": "assistant",
                "time": {"created": created, "completed": created},
                "finish": "stop", "content": [{"type": "text", "text": format!("reply {n}")}]})
        };
        writeln!(out, "{row}").unwrap();
        last = id;
    }
    out.flush().unwrap();
    last
}

#[test]
fn wire_batches_cannot_suppress_live_events() {
    use crate::bridge::shim_v4::Batch;

    let wire = json!({"lineage": "lineage", "base": null, "messages": [],
        "steps": [], "refusal": null});
    for supplied in [None, Some(false), Some(true)] {
        let mut body = wire.clone();
        if let Some(historical) = supplied {
            body["historical"] = json!(historical);
        }
        let mut batch: Batch = serde_json::from_value(body).unwrap();
        assert!(!batch.historical, "wire batches always publish live events");
        batch.historical = true;
        assert_eq!(serde_json::to_value(batch).unwrap(), wire);
    }
}

#[tokio::test]
async fn moved_file_history_publishes_no_lifecycle_but_the_next_ordinary_pass_does() {
    use std::io::Write;

    let (f, runner, session) = opencode2_setup().await;
    let path = f._dir.path().join("historical.jsonl");
    rows_file(&path, "quiet", BATCH + 2);
    let tool_reply = json!({"id": "msg_moved_tool", "type": "assistant",
        "time": {"created": 11_000, "completed": 11_001}, "finish": "stop",
        "content": [{"type": "tool", "id": "call_moved", "name": "read",
            "state": {"status": "completed", "time": {"start": 11_000, "end": 11_001},
                "content": [{"type": "text", "text": "old result"}]}}]});
    let mut out = std::fs::OpenOptions::new()
        .append(true)
        .open(&path)
        .unwrap();
    writeln!(out, "{tool_reply}").unwrap();
    drop(out);

    let before = runner.event_log(&key()).len();
    let intake = take_lines(
        &runner,
        &key(),
        &session.lineage,
        &path,
        0,
        "msg_moved_tool",
        runner.dispatch_mark(),
        &|_, _| Ok(()),
    )
    .await
    .unwrap();
    assert_eq!(intake.lines, BATCH + 3);
    assert_eq!(intake.batches, 2);
    for n in 0..BATCH + 2 {
        assert!(runner
            .message_stored(&key(), &format!("msg_quiet_{n:06}"))
            .unwrap());
    }
    assert!(runner.message_stored(&key(), "msg_moved_tool").unwrap());
    let events = runner.event_log(&key());
    assert_eq!(
        events[before..]
            .iter()
            .filter(|event| event["event"]["mid"]
                .as_str()
                .is_some_and(|mid| mid.starts_with("msg_quiet_") || mid == "msg_moved_tool"))
            .count(),
        0,
        "moved-file messages must not publish lifecycle events"
    );

    // The server rows read after the file still report current activity, including
    // a reply with the same content as a historical one.
    let mut live = tool_reply;
    live["id"] = json!("msg_ordinary");
    live["time"] = json!({"created": 12_000, "completed": 12_001});
    crate::opencode2::driver::ingest(
        &runner,
        &key(),
        &session.lineage,
        vec![live],
        runner.dispatch_mark(),
        None,
        |_, _| Ok(()),
    )
    .await
    .unwrap();
    assert!(runner.message_stored(&key(), "msg_ordinary").unwrap());
    let events = runner.event_log(&key());
    let lifecycle: Vec<_> = events[before..]
        .iter()
        .filter(|event| event["event"]["mid"] == "msg_ordinary")
        .map(|event| event["event"]["type"].as_str().unwrap())
        .collect();
    assert_eq!(
        lifecycle,
        [
            "message_started",
            "tool_started",
            "tool_finished",
            "message_finished"
        ]
    );
}

/// A rows file is stored a batch at a time: what the intake holds at once is one batch's
/// rows and replies, the same for a file of 50,000 messages as for one of 1,000, and
/// every message is stored, in order.
#[tokio::test]
async fn a_rows_file_is_taken_in_holding_one_batch_however_long_it_is() {
    let (f, runner, session) = opencode2_setup().await;
    let mut kept = Vec::new();
    for (prefix, count) in [("short", 1_000usize), ("long", 50_000)] {
        let path = f._dir.path().join(format!("{prefix}.jsonl"));
        let last = rows_file(&path, prefix, count);
        let intake = take_lines(
            &runner,
            &key(),
            &session.lineage,
            &path,
            0,
            &last,
            runner.dispatch_mark(),
            &|_, _| Ok(()),
        )
        .await
        .unwrap();
        assert_eq!(intake.lines, count);
        assert_eq!(intake.batches, count.div_ceil(BATCH));
        assert!(intake.wrote);
        assert_eq!(
            runner.newest_stored_mid(&key()).unwrap().as_deref(),
            Some(last.as_str())
        );
        kept.push(intake.kept_most);
    }
    // One batch of rows and its replies: half of each batch is replies.
    assert_eq!(kept, [BATCH + BATCH / 2, BATCH + BATCH / 2]);
    for n in [0usize, 1, 24_999, 49_999] {
        assert!(
            runner
                .message_stored(&key(), &format!("msg_long_{n:06}"))
                .unwrap(),
            "message {n} is stored"
        );
    }
    let numbered = runner
        .store
        .snapshot(&key(), |tx| {
            tx.entry_ordinal(&session.lineage, "msg_long_049999")
        })
        .unwrap();
    let first = runner
        .store
        .snapshot(&key(), |tx| {
            tx.entry_ordinal(&session.lineage, "msg_long_000000")
        })
        .unwrap();
    assert_eq!(
        numbered.unwrap() - first.unwrap(),
        49_999,
        "stored in order"
    );
}

/// An unfinished reply amid a file is one its old host gave up on: it is stored as it is,
/// and the messages after it too. One that is the file's newest message may still
/// finish, so the file is taken in up to it, as a server intake is.
#[tokio::test]
async fn an_unfinished_reply_amid_the_file_is_stored_and_only_the_newest_one_waits() {
    let (f, runner, session) = opencode2_setup().await;
    let path = f._dir.path().join("unfinished.jsonl");
    let rows = [
        json!({"id": "msg_u1", "type": "user", "time": {"created": 10}, "text": "one"}),
        json!({"id": "msg_a1", "type": "assistant", "time": {"created": 11}, "content": []}),
        json!({"id": "msg_u2", "type": "user", "time": {"created": 12}, "text": "two"}),
        json!({"id": "msg_a2", "type": "assistant", "time": {"created": 13}, "content": []}),
    ];
    let text: String = rows[..3].iter().map(|row| format!("{row}\n")).collect();
    std::fs::write(&path, text).unwrap();
    let intake = take_lines(
        &runner,
        &key(),
        &session.lineage,
        &path,
        0,
        "msg_u2",
        runner.dispatch_mark(),
        &|_, _| Ok(()),
    )
    .await
    .unwrap();
    assert_eq!(intake.lines, 3);
    for mid in ["msg_u1", "msg_a1", "msg_u2"] {
        assert!(
            runner.message_stored(&key(), mid).unwrap(),
            "{mid} is stored"
        );
    }
    let ordinal = |mid: &str| {
        runner
            .store
            .snapshot(&key(), |tx| tx.entry_ordinal(&session.lineage, mid))
            .unwrap()
            .unwrap()
    };
    assert_eq!(ordinal("msg_u2") - ordinal("msg_u1"), 2, "stored in order");

    // The same history with an unfinished newest reply: everything before it is taken.
    let (f, runner, session) = opencode2_setup().await;
    let path = f._dir.path().join("newest.jsonl");
    let text: String = rows.iter().map(|row| format!("{row}\n")).collect();
    std::fs::write(&path, text).unwrap();
    let intake = take_lines(
        &runner,
        &key(),
        &session.lineage,
        &path,
        0,
        "msg_a2",
        runner.dispatch_mark(),
        &|_, _| Ok(()),
    )
    .await
    .unwrap();
    assert_eq!(intake.lines, 4);
    assert!(runner.message_stored(&key(), "msg_a1").unwrap());
    assert!(runner.message_stored(&key(), "msg_u2").unwrap());
    assert!(!runner.message_stored(&key(), "msg_a2").unwrap());
}
