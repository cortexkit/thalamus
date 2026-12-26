//! What needs the store's files watched: a process that is stopped at each write, and what a read
//! costs.

use std::path::Path;
use std::process::Command;

use cortexkit_role_compaction::part::{Part, PartBody, ToolPart, ToolStatus};
use cortexkit_role_compaction::read::{Entry, Role};
use serde_json::json;

use super::watched::{passed, stop_at, take_reads};
use super::*;
use crate::{normalize, ClosedMessage, NeutralMessage, Numbered, ResultPlace, SealedPart};

fn store(root: &Path) -> Store {
    Store::open(root, DeploymentKey::new(1, &[19; 32]))
}

fn name() -> PartName {
    PartName {
        project_root: "/imaginary".into(),
        harness: "pretend-host".into(),
        session: "watched".into(),
    }
}

#[test]
fn sealed_part_io_does_not_count_as_damage() {
    let failed =
        |kind: std::io::ErrorKind| storage(SessionError::Backend(BackendError::Io(kind.into())));
    assert!(matches!(
        failed(std::io::ErrorKind::StorageFull),
        ArchiveError::Io(error) if error.kind() == std::io::ErrorKind::StorageFull
    ));
    assert!(matches!(
        failed(std::io::ErrorKind::UnexpectedEof),
        ArchiveError::Unreadable(_)
    ));
}

/// Message `ordinal` of a chat of turns with three messages: a question, a reply that calls a
/// tool, and the result. Each turn skips two part numbers, and the numbers of every seventh turn
/// are lost.
fn message(ordinal: u64) -> ClosedMessage {
    let turn = (ordinal - 1) / 3;
    let lost = turn % 7 == 6;
    // The highest number that the turn before can have used, and this turn's own first.
    let (before, first) = (turn * 4, turn * 4 + 3);
    let number = |part: Part, number: u64| if lost { part } else { part.with_tag(number) };
    let words = |text: String| {
        let body = PartBody::Text { text: text.into() };
        Part::new("words", body)
    };
    let mut results = Vec::new();
    let mut facts = serde_json::Map::new();
    let (role, tag_base, parts) = match (ordinal - 1) % 3 {
        0 => {
            let question = words(format!("question {turn}"));
            (Role::User, before, vec![number(question, first)])
        }
        1 => {
            let output = format!("answer {turn}");
            let tool = ToolPart::new(
                "call",
                "catalog",
                json!({"turn": turn}),
                ToolStatus::Completed,
            )
            .with_output_bytes(output.len() as u64)
            .with_output(output);
            let named = json!([{"tool_call_id": "call", "call_key": format!("key-{turn}"),
                "call_carrier": "thalamus-harness"}]);
            facts.insert("tool_calls".into(), named);
            let call = Part::new("call", PartBody::Tool(tool));
            (Role::Assistant, first, vec![number(call, first + 1)])
        }
        _ => {
            results.push(ResultPlace {
                call: ordinal - 1,
                call_id: "call".into(),
                index: 0,
            });
            (Role::User, first + 1, Vec::new())
        }
    };
    let mid = format!("message-{ordinal:020}");
    let mut entry = Entry::new(ordinal, mid, role, 500 + ordinal, parts);
    entry.numbers_unknown = lost && !entry.parts.is_empty();
    NeutralMessage {
        entry,
        // Numbers that are lost can have been any of the turn's.
        left_out: Default::default(),
        tag_base: Some(if lost { before + 4 } else { tag_base }),
        facts,
        results,
        results_inline: false,
        result_forms: Vec::new(),
        media: Vec::new(),
        signatures: Vec::new(),
        listed: true,
    }
}

/// Write messages up to `last`, a turn at a time with four turns to a step, from wherever the
/// files stand.
async fn write(store: &Store, last: u64, page: u64, step: u64) -> SealedPart {
    let mut writer = store.open_writer(name(), 1, 0).await.unwrap();
    loop {
        let (first, count) = match writer.pending_step() {
            Some((first, count)) => (first, count as u64),
            None => (writer.next_ordinal(), step),
        };
        if first > last {
            return writer.sealed().await.unwrap();
        }
        let end = last.min(first + count - 1);
        let ids = (first..=end)
            .map(|at| message(at).entry.mid.clone())
            .collect();
        writer.begin_step(ids).unwrap();
        while writer.next_ordinal() <= end {
            let at = writer.next_ordinal();
            let page = (at..=end.min(at + page - 1)).map(message).collect();
            writer.append_page(page).await.unwrap();
        }
        writer.seal(1).await.unwrap();
    }
}

const LAST: u64 = 24;
const STOPPED: &str = "THALAMUS_TEST_STOPPED_WRITER";

/// The process that is stopped: the test below runs it for each place.
#[tokio::test]
async fn a_writer_that_is_stopped() {
    let Ok(plan) = std::env::var(STOPPED) else {
        return;
    };
    let (at, folder) = plan.split_once(':').unwrap();
    stop_at(at.parse().unwrap());
    write(&store(Path::new(folder)), LAST, 3, 12).await;
}

/// A part of many small writes, with the process stopped before and after each write of its
/// files: a new process goes on where the files stand, and the part holds every message once.
#[tokio::test]
async fn a_part_is_finished_after_a_stop_at_any_write() {
    let whole = tempfile::tempdir().unwrap();
    let before = passed();
    let part = write(&store(whole.path()), LAST, 3, 12).await;
    let places = passed() - before;
    assert!(places > 100, "only {places} places to stop at");
    let expected: Vec<_> = (1..=LAST)
        .map(|at| normalize(message(at)).unwrap())
        .collect();
    let reader = store(whole.path()).open_reader(&part).await.unwrap();
    assert_eq!(reader.page(1, 100).await.unwrap(), expected);

    for at in 0..places {
        let folder = tempfile::tempdir().unwrap();
        let stopped = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "store::tests::a_writer_that_is_stopped"])
            .env(STOPPED, format!("{at}:{}", folder.path().display()))
            .output()
            .unwrap();
        assert!(!stopped.status.success(), "the writer passed place {at}");
        let again = write(&store(folder.path()), LAST, 3, 12).await;
        assert_eq!(again.through, part.through, "stopped at {at}");
        let reader = store(folder.path()).open_reader(&again).await.unwrap();
        assert_eq!(
            reader.page(1, 100).await.unwrap(),
            expected,
            "stopped at {at}"
        );
        for turn in 0..LAST / 3 {
            let found = reader
                .row_by_call_key("thalamus-harness", &format!("key-{turn}"))
                .await
                .unwrap();
            let found = found.map(|row| row.closed.entry.ordinal);
            assert_eq!(found, Some(turn * 3 + 2), "stopped at {at}");
        }
    }
}

/// Every number of the chat: a message, a gap, or a stretch whose numbers are lost.
#[tokio::test]
async fn each_number_finds_its_part_a_gap_or_lost_numbers() {
    let folder = tempfile::tempdir().unwrap();
    let part = write(&store(folder.path()), 63, 3, 12).await;
    let last = message(63);
    assert_eq!(Some(part.through.tag_checkpoint), last.tag_base);
    // The high mark holds when the part is opened again and goes on.
    let part = write(&store(folder.path()), 72, 9, 9).await;
    let reader = store(folder.path()).open_reader(&part).await.unwrap();
    for tag in 1..=part.through.tag_checkpoint {
        let turn = (tag - 1) / 4;
        let found = reader.row_by_tag(tag).await.unwrap();
        match (turn % 7, tag - turn * 4) {
            (6, _) => assert_eq!(found, Numbered::Unknown, "{tag}"),
            (_, 1 | 2) => assert_eq!(found, Numbered::Nothing, "{tag}"),
            (_, at) => {
                let Numbered::Row(row) = found else {
                    panic!("{tag}: {found:?}");
                };
                let entry = &row.closed.entry;
                assert_eq!(entry.ordinal, turn * 3 + at - 2, "{tag}");
                assert_eq!(entry.parts[0].tag, Some(tag));
            }
        }
    }
    let past = part.through.tag_checkpoint + 1;
    assert_eq!(reader.row_by_tag(past).await.unwrap(), Numbered::Nothing);
}

/// Opening a part and reading a page, a message by its number and a call by its key cost the same
/// few reads in a chat a hundred times as long.
#[tokio::test]
async fn a_read_costs_the_same_in_a_chat_of_any_length() {
    let mut costs = Vec::new();
    for last in [2_001, 200_001] {
        let folder = tempfile::tempdir().unwrap();
        let part = write(&store(folder.path()), last, 4_095, 4_095).await;
        assert_eq!(part.through.ordinal, last);
        let mut cost = Vec::new();
        let mut spent = |what: &'static str| cost.push((what, take_reads()));
        take_reads();
        let reader = store(folder.path()).open_reader(&part).await.unwrap();
        spent("open");
        let middle = last / 2;
        assert_eq!(reader.rows(middle, 32).await.unwrap().len(), 32);
        spent("page");
        let turn = last * 3 / 11 / 3 / 7 * 7;
        let found = reader.row_by_tag(turn * 4 + 3).await.unwrap();
        assert!(matches!(found, Numbered::Row(_)));
        spent("number");
        let key = format!("key-{turn}");
        let found = reader.row_by_call_key("thalamus-harness", &key).await;
        assert_eq!(found.unwrap().unwrap().closed.entry.ordinal, turn * 3 + 2);
        spent("call key");
        println!("{last} messages, (reads, bytes): {cost:?}");
        costs.push(cost);
    }
    for (short, long) in costs[0].iter().zip(&costs[1]) {
        let (what, (reads, _)) = *long;
        // How the cost may grow from the short chat to one a hundred times as long, which takes
        // seven doublings. A cost that followed the length would be hundreds of reads.
        let more = match what {
            // A search looks at one more block for each doubling. That block can lie in a sealed
            // file not opened before, whose index takes four reads.
            "number" => 7 * (1 + 4),
            // The library merges eight sealed files' indexes into one, and asks each merged one.
            "call key" => 8 + 2,
            _ => 6,
        };
        assert!(
            reads <= short.1 .0 + more && reads < 60,
            "{what}: {short:?}, then {long:?}"
        );
    }
}
