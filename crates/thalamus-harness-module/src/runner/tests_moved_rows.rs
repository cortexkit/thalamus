//! A moved session's history taken in from its rows file
//! (`crate::opencode2::driver::moved`): the intake holds one batch, however long the file.
use super::output_references::{key, opencode2_setup};
use super::*;
use crate::opencode2::driver::moved::{take_lines, BATCH};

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
