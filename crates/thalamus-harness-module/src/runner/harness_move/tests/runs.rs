//! The run of each message after a move without a border: the one that wrote it on the harness
//! that the chat came from.
use super::*;
use crate::bridge::shim_v4::{Batch, Message};
use crate::runner::window_ingest::{PartOfRead, ReadSoFar, Then};

const RECORDED: &str = "run_with_a_record";
const UNRECORDED: &str = "run_from_an_earlier_harness";
const NEXT: &str = "run_after_the_move";

/// A chat of three turns. The first is a run of this session, the second belongs to no run, and
/// the third is a run without a record, as a chat has it that came from another harness before.
async fn source_with_runs(shape: Shape) -> Rig {
    let turn = per_turn(shape);
    let rows = chat(shape, 3);
    let rig = uncut_source_of(shape, rows.clone()).await;
    let lineage = rig.runner.session(&rig.key).unwrap().unwrap().lineage;
    let record = json!({"run_id":RECORDED,"send_id":"typed","lineage":lineage,
        "state":"completed"});
    rig.runner
        .store
        .write(&rig.key, |tx| {
            tx.tx.execute(
                "INSERT INTO harness_runner_run(session_ref,run_id,seq,record,summary)
                 VALUES (?1,?2,1000,?3,?3)",
                rusqlite::params![rig.key, RECORDED, record.to_string()],
            )?;
            for (nth, row) in rows.iter().enumerate() {
                let run = match nth / turn {
                    0 => Some(RECORDED),
                    1 => None,
                    _ => Some(UNRECORDED),
                };
                // The rig indexes every message as a user's.
                let role = match shape {
                    Shape::ClaudeCode => &row["message"]["role"],
                    _ => &row["type"],
                };
                tx.tx.execute(
                    "UPDATE harness_runner_entry SET run_id=?3,role=?4
                     WHERE session_ref=?1 AND mid=?2",
                    rusqlite::params![rig.key, row["id"].as_str(), run, role.as_str()],
                )?;
            }
            Ok(())
        })
        .unwrap();
    rig
}

/// What `session.read` says of each message: its id, its run and whether it ends that run.
async fn runs_read(rig: &Rig) -> Vec<(String, Option<String>, bool)> {
    let page = read(rig, "session.read", json!({"from_ordinal":1,"limit":100}))
        .await
        .unwrap();
    let rows = page["messages"].as_array().unwrap().iter();
    rows.map(|row| {
        (
            row["mid"].as_str().unwrap().to_owned(),
            row["run"]["run_id"].as_str().map(str::to_owned),
            row["run"]["final"] == true,
        )
    })
    .collect()
}

/// Each run ends once: on the last of its messages.
fn assert_ends(case: &str, read: &[(String, Option<String>, bool)]) {
    for (at, (mid, run, ends)) in read.iter().enumerate() {
        let last = run.is_some() && read[at + 1..].iter().all(|(_, later, _)| later != run);
        assert_eq!(*ends, last, "{case}: {mid} in {read:?}");
    }
}

/// The runs of `read` in order, each named once for the messages in a row that it has.
fn in_order(read: &[(String, Option<String>, bool)]) -> Vec<Option<&str>> {
    let mut runs: Vec<_> = read.iter().map(|(_, run, _)| run.as_deref()).collect();
    runs.dedup();
    runs
}

/// The started destination of `moved`, before its harness's history is taken in.
pub(super) async fn started(shape: Shape, moved: &Output) -> Rig {
    crate::runner_assembly::use_for_stand_in();
    let mut rig = Rig::new(shape, Vec::new()).await;
    let mut session = rig.runner.session(&rig.key).unwrap().unwrap();
    let lineage = "lin_move_runs";
    session.lineage = lineage.into();
    let list = &moved.finished.list;
    let newest = list.newest.clone().unwrap();
    let settled = moved.finished.after_border.as_ref().unwrap();
    let checkpoint = settled.checkpoint;
    let after = AfterBorder {
        border: Border::new(0, "", 0),
        marker: settled.marker.clone(),
        resumes_above: settled.high.max(list.tag_floor),
    };
    let messages = list.messages.beside().unwrap();
    rig.runner
        .store
        .write(&rig.key, |tx| {
            // The rig's own chat goes: a destination's name is unused until its start.
            for table in [
                "harness_runner_session",
                "harness_runner_lineage",
                "harness_runner_window",
                "runner_compaction_session",
            ] {
                tx.tx.execute(
                    &format!("DELETE FROM {table} WHERE session_ref=?1"),
                    [&rig.key],
                )?;
            }
            runner_snapshot::stage_translation(
                tx.tx,
                runner_snapshot::Translation {
                    destination: &rig.key,
                    harness: shape.harness(),
                    session: &session.session,
                    lineage,
                    last_activity: 1,
                    moved: Moved {
                        through: moved
                            .finished
                            .cut
                            .as_ref()
                            .map_or_else(String::new, |cut| cut.mid.clone()),
                        checkpoint,
                    },
                    move_in_tag_floor: Some(after.resumes_above),
                    newest: &newest.mid,
                    ordinal: newest.ordinal,
                    numbers: settled.numbers,
                    border: Some(after),
                    messages: &messages,
                    runs: &[],
                },
            )
            .unwrap();
            tx.put_session(&session, 1_000_000)?;
            assert!(runner_snapshot::take_pending(tx.tx, &rig.key).unwrap());
            // Host start lets the intake take the newest message in like the others.
            tx.tx.execute(
                "DELETE FROM harness_runner_message_index WHERE session_ref=?1",
                [&rig.key],
            )?;
            Ok(())
        })
        .unwrap();
    rig.restart();
    rig
}

/// Hand `rows` to the runner as the harness's intake does.
pub(super) async fn take_in(rig: &Rig, rows: &[Value]) {
    let messages = rows
        .iter()
        .map(|row| {
            // Claude Code's intake hands over the message alone, the others the whole row.
            let message = match rig.shape {
                Shape::ClaudeCode => row["message"].clone(),
                _ => row.clone(),
            };
            Message {
                mid: row["id"].as_str().unwrap().to_owned(),
                live: false,
                point_read: false,
                tag_rendered: None,
                digest: crate::runner::store::transcript::digest(&message),
                edit: None,
                tags: Vec::new(),
                message,
            }
        })
        .collect();
    let batch = Batch {
        historical: false,
        lineage: rig.runner.session(&rig.key).unwrap().unwrap().lineage,
        base: None,
        messages,
        steps: Vec::new(),
        refusal: None,
    };
    let part = PartOfRead {
        order: None,
        so_far: &ReadSoFar::default(),
        then: Then::MoreOfTheTurn,
    };
    let read_at = rig.runner.dispatch_mark();
    rig.runner
        .batch_of_read(&rig.key, batch, read_at, part)
        .await
        .unwrap();
    rig.host.rows.lock().unwrap().extend(rows.iter().cloned());
}

fn is_billed(rig: &Rig) -> bool {
    rig.runner
        .store
        .read(&rig.key, |tx| tx.session_usage())
        .unwrap()
        .is_some()
}

/// Every message of the list that names a source message has that one's run.
fn assert_carried(
    case: &str,
    list: &Value,
    before: &[(String, Option<String>, bool)],
    run_of: impl Fn(&str) -> Option<String>,
) {
    let mut runs = 0;
    for row in list["messages"].as_array().unwrap() {
        let Some(source) = row["source_mid"].as_str().filter(|_| row["entry"].is_u64()) else {
            continue;
        };
        let (_, run, _) = before.iter().find(|(mid, ..)| mid == source).unwrap();
        runs += usize::from(run.is_some());
        assert_eq!(run_of(row["mid"].as_str().unwrap()), *run, "{case}: {row}");
    }
    assert!(runs > 0, "{case}: the source has no runs");
}

/// Every direction names the run of each message it writes, also of the results that become
/// messages of their own.
#[tokio::test]
async fn sealed_import_names_the_run_of_every_active_message() {
    for (shape, direction) in DIRECTIONS {
        let case = format!("{shape:?} to {}", direction.target());
        let rig = source_with_runs(shape).await;
        let before = runs_read(&rig).await;
        assert_eq!(
            in_order(&before),
            [Some(RECORDED), None, Some(UNRECORDED)],
            "{case}"
        );
        assert_ends(&case, &before);
        let moved = moved(&rig, direction, None).await.unwrap();
        let messages = moved.finished.list.messages.beside().unwrap();
        let run_of = |mid: &str| {
            messages
                .iter()
                .find(|message| message.mid == mid)
                .and_then(|message| message.beside.as_ref())
                .and_then(|beside| beside.facts.run.as_ref())
                .map(|run| run.run_id.clone())
        };
        assert_carried(&case, &moved.list, &before, run_of);
        let rows = moved.rows.iter();
        let mut in_rows: Vec<_> = rows
            .map(|row| run_of(row["id"].as_str().unwrap()))
            .collect();
        in_rows.dedup();
        assert_eq!(
            in_rows,
            [Some(RECORDED.to_owned()), None, Some(UNRECORDED.to_owned())],
            "{case}"
        );
    }
}

async fn assert_reads_alike_there(shape: Shape, direction: Direction, to: Shape) {
    let case = format!("{shape:?} to {to:?}");
    let source = source_with_runs(shape).await;
    let before = runs_read(&source).await;
    let moved = moved(&source, direction, None).await.unwrap();
    let rig = started(to, &moved).await;
    // The history comes in several batches. One of them ends within the first turn.
    for rows in moved.rows.chunks(2) {
        take_in(&rig, rows).await;
    }
    let after = runs_read(&rig).await;
    assert_eq!(after.len(), moved.rows.len(), "{case}");
    assert_carried(&case, &moved.list, &before, |mid| {
        let (_, run, _) = after.iter().find(|(own, ..)| own == mid).unwrap();
        run.clone()
    });
    assert_eq!(
        in_order(&after),
        [Some(RECORDED), None, Some(UNRECORDED)],
        "{case}"
    );
    assert_ends(&case, &after);
    assert!(!is_billed(&rig), "{case}: the source counted these replies");
    assert!(
        rig.runner.run_origin(&rig.key, UNRECORDED).is_none()
            && rig.runner.run_origin(&rig.key, RECORDED).is_none(),
        "{case}: a message that was brought along started a run"
    );
}

/// The answers of a chat that goes from Claude Code to OpenCode 2 read under the runs that wrote
/// them, and each run ends on its last message.
#[tokio::test]
async fn answers_keep_their_runs_from_claude_code_to_opencode() {
    assert_reads_alike_there(Shape::ClaudeCode, Direction::ToOpenCode, Shape::Opencode2).await;
}

#[tokio::test]
async fn answers_keep_their_runs_from_opencode_to_claude_code() {
    assert_reads_alike_there(Shape::Opencode2, Direction::ToClaude, Shape::ClaudeCode).await;
}

/// What comes after the messages that a move brought is new: a reply without a prompt belongs to
/// no run, and the first prompt to its own. The old chat's last run still ends where it did.
#[tokio::test]
async fn the_first_message_after_a_move_has_a_run_of_its_own() {
    for (shape, direction, to) in [
        (Shape::ClaudeCode, Direction::ToOpenCode, Shape::Opencode2),
        (Shape::Opencode2, Direction::ToClaude, Shape::ClaudeCode),
    ] {
        let case = format!("{shape:?} to {to:?}");
        let source = source_with_runs(shape).await;
        let moved = moved(&source, direction, None).await.unwrap();
        let rig = started(to, &moved).await;
        take_in(&rig, &moved.rows).await;
        let brought = runs_read(&rig).await;

        take_in(&rig, &[answer(to, 9_000, 90_000)]).await;
        assert!(!is_billed(&rig), "{case}: it belongs to no run");
        let lineage = rig.runner.session(&rig.key).unwrap().unwrap().lineage;
        let prompt = to.prompt(9_001, 90_010);
        rig.runner
            .store
            .write(&rig.key, |tx| {
                tx.put_run(
                    NEXT,
                    &json!({"run_id":NEXT,"lineage":lineage,"send_id":"next",
                        "state":"completed"}),
                )?;
                // As the receipt of the send binds it.
                tx.bind_mid_owner(prompt[0]["id"].as_str().unwrap(), NEXT, None)
            })
            .unwrap();
        take_in(&rig, &[prompt[0].clone(), answer(to, 9_002, 90_020)]).await;

        let after = runs_read(&rig).await;
        assert_eq!(after[..brought.len()], brought[..], "{case}");
        let new: Vec<_> = after[brought.len()..]
            .iter()
            .map(|(_, run, ends)| (run.as_deref(), *ends))
            .collect();
        assert_eq!(
            new,
            [(None, false), (Some(NEXT), false), (Some(NEXT), true)],
            "{case}"
        );
        assert!(is_billed(&rig), "{case}: the new reply counts");
    }
}

/// The runs wait with the staged session: nothing of them is in the store's own rows before the
/// start, and an abort leaves none of them.
#[tokio::test]
async fn an_aborted_move_leaves_no_runs_behind() {
    let (f, _, request) = super::super::source(false).await;
    let reference = &request.session_ref;
    f.runner.set_harness_move_root(f._dir.path().to_path_buf());
    let written = f.runner.entry_runs(reference);
    let run = written.last().unwrap().1.clone();
    assert!(run.is_some(), "the source's answer has a run");
    let (head, intent, _, _) = record_sealed(&f.runner, Direction::ToClaude, &request).unwrap();
    let files = Files::new(f._dir.path(), &intent, hosts());
    let ready = f
        .runner
        .stage_translation(&files, &head, reference, &intent)
        .await
        .unwrap();
    f.runner
        .publish_translation(&head, &files, &intent, &ready)
        .await
        .unwrap();

    let staged = || -> Option<Value> {
        let read = |conn: &rusqlite::Connection| {
            use rusqlite::OptionalExtension as _;
            conn.query_row(
                "SELECT snapshot FROM harness_runner_pending_import WHERE session_ref=?1",
                [&intent.destination],
                |row| row.get::<_, Vec<u8>>(0),
            )
            .optional()
        };
        let bytes = f.store.with_read(read).unwrap()?;
        Some(serde_json::from_slice(&bytes).unwrap())
    };
    let owners = || -> i64 {
        f.store
            .with_read(|conn| {
                conn.query_row(
                    "SELECT count(*) FROM harness_runner_mid_owner WHERE session_ref=?1",
                    [&intent.destination],
                    |row| row.get(0),
                )
            })
            .unwrap()
    };
    let snapshot = staged().unwrap();
    let table = &snapshot["tables"]["harness_runner_moved_message"];
    let index = |name| {
        table["columns"]
            .as_array()
            .unwrap()
            .iter()
            .position(|column| column == name)
            .unwrap()
    };
    let mid = index("mid");
    let beside = index("beside");
    let rows = table["rows"].as_array().unwrap();
    let run_of = |row: &Value| {
        let facts: Value = serde_json::from_str(row[beside].as_str().unwrap_or("null")).unwrap();
        facts["facts"]["run"]["run_id"].as_str().map(str::to_owned)
    };
    let newest = rows.iter().find(|row| row[mid] == ready.tail.mid).unwrap();
    assert_eq!(run_of(newest), run, "{rows:?}");
    let with_a_run = written.iter().filter(|(_, run)| run.is_some()).count();
    assert_eq!(
        rows.iter().filter(|row| run_of(row).is_some()).count(),
        with_a_run,
        "{rows:?}"
    );
    assert_eq!(owners(), 0, "the destination hasn't started");

    let abort = Abort {
        session_ref: reference.clone(),
    };
    assert_eq!(
        f.runner.abort_translation(abort).await.unwrap(),
        json!({"aborted":true})
    );
    assert!(staged().is_none());
    assert_eq!(owners(), 0);
}
