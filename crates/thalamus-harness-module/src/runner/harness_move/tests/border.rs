//! A move that leaves the chat's closed messages behind: it translates only the messages
//! after a border, and the destination counts on from there.
use super::*;
use crate::neutral::antigravity::StepNames;
use crate::runner::compaction::rig::{surface, NoJournalHostFacts, Rig, Shape};
use crate::runner::harness_move::{AfterBorder, Border};
use crate::runner::store::tool_call_records::{CallState, ToolCallRecord};
use crate::runner::{Undo, UndoWitness};
use cortexkit_role_compaction::move_list::MoveList as MoveList2;
use cortexkit_role_compaction::read::{Entry, Role};
use cortexkit_role_compaction::view::{Edit, EditOp, InsertAt, InsertedMessage, View};
use std::sync::atomic::Ordering;

const PNG: &str = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mNk+M9QDwADhgGAWjR9awAAAABJRU5ErkJggg==";

const DIRECTIONS: [(Shape, Direction); 4] = [
    (Shape::Opencode2, Direction::ToClaude),
    (Shape::ClaudeCode, Direction::ToOpenCode),
    (Shape::Opencode2, Direction::ToAntigravity),
    (Shape::ClaudeCode, Direction::ToAntigravity),
];

/// The pairs whose destination a rig can stand in for. Pi has none without a border.
const HOSTED: [(Shape, Direction); 4] = [
    (Shape::Opencode2, Direction::ToPi),
    (Shape::ClaudeCode, Direction::ToPi),
    (Shape::Opencode2, Direction::ToClaude),
    (Shape::ClaudeCode, Direction::ToOpenCode),
];

/// A model reply without calls: row `n`.
pub(super) fn answer(shape: Shape, n: usize, at: u64) -> Value {
    let (id, text) = (
        crate::runner::compaction::rig::mid(n),
        format!("answer {n}"),
    );
    match shape {
        Shape::ClaudeCode => json!({"id":id,"type":"message","role":"assistant",
            "message":{"role":"assistant","content":[{"type":"text","text":text}]},
            "time":{"created":at},"model":"claude-opus-5"}),
        Shape::Pi => crate::runner::compaction::rig::pi_row(
            n,
            at,
            json!({"role":"assistant","content":[{"type":"text","text":text}],"timestamp":at,
                "api":"anthropic-messages","provider":"anthropic","model":"claude-opus-5",
                "stopReason":"stop"}),
        ),
        Shape::Opencode2 => json!({"id":id,"type":"assistant","time":{"created":at,"completed":at},
            "content":[{"type":"text","text":text}]}),
    }
}

/// `turns` turns, each a prompt, two model steps with a call each, and an answer. The first
/// step of every turn uses the same call id, and every third prompt carries a picture.
pub(super) fn chat(shape: Shape, turns: usize) -> Vec<Value> {
    let mut rows = Vec::new();
    let at = |n: usize| 1_000 + 10 * n as u64;
    for turn in 0..turns {
        let n = rows.len();
        let mut prompt = shape.prompt(n, at(n)).remove(0);
        if turn % 3 == 1 {
            if shape == Shape::ClaudeCode {
                let text = prompt["message"]["content"].take();
                prompt["message"]["content"] = json!([{"type":"text","text":text},
                    {"type":"image","source":{"type":"base64","media_type":"image/png","data":PNG}}]);
            } else {
                prompt["files"] =
                    json!([{"mime":"image/png","data":PNG,"source":{"type":"inline"}}]);
            }
        }
        rows.push(prompt);
        for step in 0..2 {
            let n = rows.len();
            for row in shape.step(n, at(n)) {
                rows.push(if step == 0 {
                    let text = row.to_string();
                    let prefix = if shape == Shape::ClaudeCode {
                        "toolu"
                    } else {
                        "call"
                    };
                    let own = format!("\"{prefix}_{n}\"");
                    serde_json::from_str(&text.replace(&own, "\"call_again\"")).unwrap()
                } else {
                    row
                });
            }
        }
        let n = rows.len();
        rows.push(answer(shape, n, at(n)));
    }
    rows
}

/// The rows of one turn of [`chat`].
pub(super) fn per_turn(shape: Shape) -> usize {
    chat(shape, 1).len()
}

/// A chat of about 40 messages.
pub(super) fn turns(shape: Shape) -> usize {
    40usize.div_ceil(per_turn(shape))
}

pub(super) fn make_movable(rig: &Rig) {
    rig.rewrite(|session| {
        session.launch.agent = Some("synthetic-agent".into());
        session.launch.native_id = Some(serde_json::from_value(json!("native-source")).unwrap());
        if let Some(scope) = &mut session.launch.scope {
            scope.project_id = Some("prj_colors".into());
        }
    });
}

/// A chat holding `rows` that can move to either harness, read with the module's own readers.
async fn source_rig(shape: Shape, rows: Vec<Value>) -> Rig {
    crate::runner_assembly::use_for_stand_in();
    Rig::with_hosts(shape, rows, &[Shape::Opencode2, Shape::ClaudeCode]).await
}

/// A frozen-ready source holding `rows`, of which nothing was ever summarized.
pub(super) async fn uncut_source_of(shape: Shape, rows: Vec<Value>) -> Rig {
    let mut rig = source_rig(shape, rows).await;
    let (system, tools) = surface();
    rig.index();
    rig.step(&system, &tools).await;
    make_movable(&rig);
    rig
}

/// A frozen-ready source holding `rows`, whose plan never named a compaction provider. How its
/// messages are stored depends on that, so it is said before the first one is.
pub(super) async fn unprovided_source_of(shape: Shape, rows: Vec<Value>) -> Rig {
    let mut rig = source_rig(shape, rows).await;
    rig.rewrite(|session| session.compaction = None);
    rig.restart();
    rig.index();
    make_movable(&rig);
    rig
}

/// A frozen-ready source holding `rows`, whose applied view cuts through the row `kept`
/// rows before the newest.
pub(super) async fn source_of(shape: Shape, rows: Vec<Value>, kept: usize) -> Rig {
    let mut rig = source_rig(shape, rows).await;
    let (system, tools) = surface();
    rig.index();
    rig.step(&system, &tools).await;
    rig.hand_over(kept).await;
    rig.step(&system, &tools).await;
    make_movable(&rig);
    rig
}

/// A message's number, its id, and the numbers of its first and last numbered part.
pub(super) type Numbered = (u64, String, Option<(u64, u64)>);

pub(super) fn numbers(rig: &Rig) -> Vec<Numbered> {
    rig.runner
        .store
        .read(&rig.key, |tx| tx.message_number_rows())
        .unwrap()
}

/// The border at the source's message `ordinal`, as the sealed file would name it.
fn border(rig: &Rig, ordinal: u64) -> Border {
    let rows = numbers(rig);
    let mid = rows.iter().find(|row| row.0 == ordinal).unwrap().1.clone();
    let tag = rows
        .iter()
        .filter(|row| row.0 <= ordinal)
        .filter_map(|row| row.2)
        .map(|(_, high)| high)
        .max()
        .unwrap();
    Border::new(ordinal, mid, tag)
}

struct Output {
    finished: Finished,
    /// The list of version 2, with a border.
    sealed: Option<MoveList2>,
    list: Value,
    /// The destination's rows in the form its own mapping reads.
    rows: Vec<Value>,
    /// What the translation wrote.
    bytes: Vec<u8>,
}

pub(super) fn journal_rows(bytes: &[u8]) -> Vec<Value> {
    let mut file = tempfile::NamedTempFile::new().unwrap();
    file.write_all(bytes).unwrap();
    let mut journal = Journal::new(file.path());
    journal.refresh().unwrap();
    let mids: Vec<String> = journal
        .entries(true)
        .unwrap()
        .into_iter()
        .map(|entry| entry.mid)
        .collect();
    let ids: Vec<&str> = mids.iter().map(String::as_str).collect();
    let mut rows = journal.transcript_rows(true, &ids).unwrap();
    ids.iter().map(|id| rows.remove(*id).unwrap()).collect()
}

/// The messages of the Pi journal `bytes`, as the module's own reader of Pi's files gives them.
pub(super) fn pi_rows(bytes: &[u8]) -> Vec<Value> {
    let mut file = tempfile::NamedTempFile::new().unwrap();
    file.write_all(bytes).unwrap();
    let native = hosts().pi_header(file.path()).unwrap().unwrap()["id"].clone();
    hosts()
        .import_pi_rows(file.path(), native.as_str().unwrap())
        .unwrap()
        .into_iter()
        .filter(|row| row["type"] != "compaction")
        .collect()
}

async fn moved(
    rig: &Rig,
    direction: Direction,
    border: Option<&Border>,
) -> Result<Output, Refusal> {
    moved_with(rig, direction, border, |_| {}).await
}

/// Pi's file names the folder Pi runs in as Pi resolves it, so that folder has to exist.
fn runs_in_a_real_folder(rig: &Rig) {
    let folder = std::env::temp_dir().canonicalize().unwrap();
    rig.rewrite(|session| session.project_root = folder.to_str().unwrap().into());
}

/// [`moved`], whose list `change` alters before it is held against what was written.
async fn moved_with(
    rig: &Rig,
    direction: Direction,
    border: Option<&Border>,
    change: impl FnOnce(&mut MoveList2),
) -> Result<Output, Refusal> {
    if direction == Direction::ToPi {
        runs_in_a_real_folder(rig);
    }
    let (finished, bytes, sealed) = rig
        .runner
        .test_translate(
            &rig.key,
            direction,
            &target_model(),
            border,
            hosts(),
            change,
        )
        .await?;
    let rows = match direction {
        Direction::ToClaude => journal_rows(&bytes),
        Direction::ToOpenCode => serde_json::from_slice::<Value>(&bytes).unwrap()["messages"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|row| row["type"] != "compaction")
            .cloned()
            .collect(),
        Direction::ToAntigravity => String::from_utf8(bytes.clone())
            .unwrap()
            .lines()
            .enumerate()
            .map(|(index, line)| {
                agy::body(
                    &format!("step-{index}"),
                    &serde_json::from_str(line).unwrap(),
                )
            })
            .collect(),
        Direction::ToPi => pi_rows(&bytes),
    };
    Ok(Output {
        list: serde_json::to_value(&finished.list).unwrap(),
        finished,
        sealed,
        rows,
        bytes,
    })
}

pub(super) fn mapped(
    direction: Direction,
    rows: &[Value],
    first: u64,
    checkpoint: u64,
) -> Vec<Entry> {
    crate::neutral::mapping::map_numbered_rows(
        direction.target(),
        rows,
        &Default::default(),
        first,
        checkpoint,
    )
    .unwrap_or_else(|_| panic!("the moved rows don't map"))
    .0
}

/// `list`'s rows with every destination number lowered by `by`, and Antigravity's step ids,
/// which count from the conversation's own start, lowered by `steps` and named as in a chat that
/// moved without its closed messages.
fn shifted(rows: &[Value], by: i64, steps: i64) -> Vec<Value> {
    rows.iter()
        .cloned()
        .map(|mut row| {
            for member in ["entry", "merged_into"] {
                if let Some(at) = row[member].as_i64() {
                    row[member] = json!(at - by);
                }
            }
            if let Some(step) = row["mid"]
                .as_str()
                .and_then(|mid| mid.strip_prefix("step-"))
            {
                let names = StepNames::after_border(Uuid::from_u128(7));
                row["mid"] = json!(names.mid(step.parse::<i64>().unwrap() - steps));
            }
            row
        })
        .collect()
}

#[tokio::test]
async fn harness_move_after_a_border_is_the_tail_of_the_whole_move() {
    for (shape, direction) in DIRECTIONS {
        let case = format!("{shape:?} to {}", direction.target());
        let turn = per_turn(shape);
        let rig = source_of(shape, chat(shape, turns(shape)), 2 * turn).await;
        let border = border(&rig, 4 * turn as u64);
        let whole = moved(&rig, direction, None).await.unwrap();
        let bodies = rig.host.messages.load(Ordering::Relaxed);
        let tail = moved(&rig, direction, Some(&border)).await.unwrap();
        let used = turns(shape) * turn - border.ordinal as usize;
        // The check of the border reads the first message after it once more.
        assert!(
            rig.host.messages.load(Ordering::Relaxed) - bodies <= used + 1,
            "{case} read closed messages"
        );

        let rows = whole.list["messages"].as_array().unwrap();
        let from = rows
            .iter()
            .position(|row| row["source_entry"] == border.ordinal + 1)
            .unwrap();
        let first = rows[from]["entry"].as_i64().unwrap();
        let by = first - (border.ordinal as i64 + 1);
        let mut expected = shifted(&rows[from..], by, first - 1);
        // The full translation has no earlier file. The partial one qualifies
        // every hash id with the destination journal, including new prompts.
        let qualify = |row: &mut Value, field: &str| {
            if direction == Direction::ToClaude {
                if let Some(mid) = row[field].as_str() {
                    row[field] = json!(format!("{mid}.m00000000000000000000000000000007"));
                }
            }
        };
        for row in &mut expected {
            qualify(row, "mid");
        }
        assert_eq!(json!(expected), tail.list["messages"], "{case}");
        assert_eq!(
            tail.list["messages"][0]["entry"],
            border.ordinal + 1,
            "{case}"
        );
        assert_eq!(whole.list["tag_floor"], tail.list["tag_floor"], "{case}");
        // The newest message's digest covers its part numbers.
        assert_eq!(
            whole.list["newest"]["digest"], tail.list["newest"]["digest"],
            "{case}"
        );
        assert_eq!(
            tail.list["newest"]["ordinal"].as_i64().unwrap(),
            whole.list["newest"]["ordinal"].as_i64().unwrap() - by,
            "{case}"
        );

        let kept = whole.rows.len() - (first as usize - 1);
        assert_eq!(tail.rows.len(), kept, "{case}");
        let whole_entries = mapped(direction, &whole.rows, 1, 0);
        let tail_entries = mapped(
            direction,
            &tail.rows,
            border.ordinal + 1,
            border.tag_checkpoint,
        );
        for (whole_entry, entry) in whole_entries[first as usize - 1..]
            .iter()
            .zip(&tail_entries)
        {
            assert_eq!(entry.ordinal as i64, whole_entry.ordinal as i64 - by);
            assert_eq!(entry.digest, whole_entry.digest, "{case} {}", entry.mid);
            assert_eq!(entry.parts, whole_entry.parts, "{case} {}", entry.mid);
        }
        let without_step = |rows: &[Value]| -> Vec<Value> {
            rows.iter()
                .cloned()
                .map(|mut row| {
                    if direction == Direction::ToAntigravity {
                        row["id"] = Value::Null;
                    }
                    if direction == Direction::ToClaude {
                        // A reply next to the marker can be stored without these.
                        row["model"] = Value::Null;
                        row["usage"] = Value::Null;
                    }
                    if direction == Direction::ToClaude && row["role"] == "user" {
                        // Claude Code's file dates these by the request that first carried
                        // them, and the two moves have their marker at different places.
                        row["time"] = Value::Null;
                    }
                    row
                })
                .collect()
        };
        let mut expected = without_step(&whole.rows[first as usize - 1..]);
        for row in &mut expected {
            qualify(row, "id");
        }
        for (at, (whole, tail)) in expected.iter().zip(&without_step(&tail.rows)).enumerate() {
            for member in [
                "id", "type", "role", "message", "content", "text", "parts", "time",
            ] {
                assert_eq!(whole[member], tail[member], "{case}: {member} of row {at}");
            }
            assert_eq!(whole, tail, "{case}: row {at}");
        }
    }
}

/// What a move may have written by the time it is refused: its record and the source's fence.
fn move_rows(rig: &Rig) -> i64 {
    rig.runner
        .store
        .read(&rig.key, |tx| {
            tx.tx.query_row(
                "SELECT (SELECT count(*) FROM runner_move_reply) + (SELECT count(*) FROM runner_move_cut)
                    + (SELECT count(*) FROM runner_move_freeze)",
                [],
                |row| row.get(0),
            )
        })
        .unwrap()
}

#[tokio::test]
async fn harness_move_refuses_a_misplaced_border_before_it_writes_anything() {
    let shape = Shape::ClaudeCode;
    let (turn, rows) = (per_turn(shape), chat(shape, turns(shape)));
    // The view cuts through the results of a turn's first step: one message of the group
    // before it holds the calls.
    let results = 5 * turn + 2;
    let rig = source_of(shape, rows.clone(), rows.len() - results - 1).await;
    let root = tempfile::tempdir().unwrap();
    let root = root.path().canonicalize().unwrap();
    rig.runner.set_harness_move_root(root.clone());
    let at = |ordinal: usize| border(&rig, ordinal as u64);
    let cases = [
        (
            "another message's id",
            Border::new((4 * turn) as u64, at(4).mid, at(4 * turn).tag_checkpoint),
            "sealed_mismatch",
        ),
        (
            "a number the chat doesn't have",
            Border::new(9_000, at(4 * turn).mid, at(4 * turn).tag_checkpoint),
            "sealed_mismatch",
        ),
        (
            "between calls and their results",
            at(2 * turn + 2),
            "border_splits_tools",
        ),
        ("in the cut's own group", at(results), "border_past_cut"),
        ("at the cut", at(results + 1), "border_past_cut"),
        ("after the cut", at(results + 3), "border_past_cut"),
    ];
    for (case, border, reason) in cases {
        let request = Translate {
            session_ref: rig.key.clone(),
            to: OPENCODE2.into(),
            model: target_model(),
            session_name: None,
            through_mid: Some(rows.last().unwrap()["id"].as_str().unwrap().into()),
            dry_run: false,
            border: Some(border),
        };
        let refusal = rig.runner.translate(request).await.unwrap_err();
        assert_eq!(refusal.code, "harness_move_package_invalid", "{case}");
        assert_eq!(refusal.detail, Some(json!({"reason": reason})), "{case}");
        assert_eq!(move_rows(&rig), 0, "{case}");
        assert_eq!(std::fs::read_dir(&root).unwrap().count(), 0, "{case}");
    }
    // The group before the cut's is a good place.
    rig.runner
        .test_translate(
            &rig.key,
            Direction::ToOpenCode,
            &target_model(),
            Some(&at(5 * turn + 1)),
            hosts(),
            |_| {},
        )
        .await
        .unwrap();
}

#[tokio::test]
async fn harness_move_keeps_the_recorded_border_across_a_restart() {
    let shape = Shape::ClaudeCode;
    let turn = per_turn(shape);
    let mut rig = source_of(shape, chat(shape, turns(shape)), 2 * turn).await;
    let recorded = border(&rig, 4 * turn as u64);
    let later = border(&rig, 5 * turn as u64);
    let request = |border: Option<&Border>| Translate {
        session_ref: rig.key.clone(),
        to: OPENCODE2.into(),
        model: target_model(),
        session_name: None,
        through_mid: None,
        dry_run: false,
        border: border.cloned(),
    };
    let (again, none, other) = (
        request(Some(&recorded)),
        request(None),
        request(Some(&later)),
    );
    rig.runner
        .freeze_translation(Direction::ToOpenCode, &again)
        .unwrap();
    rig.restart();
    for request in [&none, &again] {
        let (_, intent, _, _) = rig
            .runner
            .freeze_translation(Direction::ToOpenCode, request)
            .unwrap();
        assert_eq!(intent.border.as_ref(), Some(&recorded));
    }
    let refusal = rig
        .runner
        .freeze_translation(Direction::ToOpenCode, &other)
        .err()
        .unwrap();
    assert_eq!(refusal.detail, Some(json!({"reason": "sealed_mismatch"})));
    // The request's own row holds no border, so a caller can't be told apart by it.
    let stored: String = rig
        .runner
        .store
        .read(&rig.key, |tx| {
            tx.tx
                .query_row("SELECT request FROM runner_move_reply", [], |row| {
                    row.get(0)
                })
        })
        .unwrap();
    assert!(!stored.contains("border"), "{stored}");
}

#[tokio::test]
async fn harness_move_without_a_border_records_none() {
    let shape = Shape::ClaudeCode;
    let turn = per_turn(shape);
    let rig = source_of(shape, chat(shape, 3), turn).await;
    rig.runner
        .freeze_translation(
            Direction::ToOpenCode,
            &Translate {
                session_ref: rig.key.clone(),
                to: OPENCODE2.into(),
                model: target_model(),
                session_name: None,
                through_mid: None,
                dry_run: false,
                border: None,
            },
        )
        .unwrap();
    let stored: String = rig
        .runner
        .store
        .read(&rig.key, |tx| {
            tx.tx
                .query_row("SELECT reply FROM runner_move_reply", [], |row| row.get(0))
        })
        .unwrap();
    assert!(!stored.contains("border"), "{stored}");
}

/// A moved message must not get an id a closed message has. OpenCode's import chooses its
/// ids, so it takes another one; Claude Code derives them from the content.
#[tokio::test]
async fn harness_move_never_repeats_a_closed_messages_id() {
    for (shape, direction) in &HOSTED {
        let turn = per_turn(*shape);
        let rows = chat(*shape, turns(*shape));
        let rig = source_of(*shape, rows.clone(), 2 * turn).await;
        let at = border(&rig, 4 * turn as u64);
        let first = moved(&rig, *direction, Some(&at)).await.unwrap();
        let taken = first.rows[0]["id"].as_str().unwrap().to_owned();
        let mut repeated = rows;
        repeated[0]["id"] = json!(taken);
        let rig = source_of(*shape, repeated, 2 * turn).await;
        let again = moved(&rig, *direction, Some(&at)).await;
        if *direction != Direction::ToClaude {
            let again = again.unwrap();
            let id = again.rows[0]["id"].as_str().unwrap();
            assert_ne!(id, taken);
            assert_eq!(again.list["messages"][0]["mid"], id);
        } else {
            let refusal = again.err().unwrap();
            assert_eq!(refusal.code, "message_id_repeated");
            assert_eq!(refusal.detail, Some(json!({"mid": taken})));
        }
    }
}

struct Listed(Vec<String>);

#[async_trait::async_trait]
impl UndoWitness for Listed {
    async fn holds(&self, mid: &str) -> Result<bool, String> {
        Ok(self.0.iter().any(|id| id == mid))
    }
    async fn listed_older(&self) -> Result<(Vec<String>, bool), String> {
        Ok((self.0.iter().rev().skip(1).cloned().collect(), true))
    }
}

/// A person's undo of the host's newest `n` messages.
pub(super) async fn undo(rig: &Rig, n: usize) {
    let ids: Vec<String> = {
        let mut rows = rig.host.rows.lock().unwrap();
        let keep = rows.len() - n;
        rows.truncate(keep);
        rows.iter()
            .map(|row| row["id"].as_str().unwrap().to_owned())
            .collect()
    };
    let survivor = ids.last().cloned();
    let undone = rig
        .runner
        .undo_in_place(&rig.key, survivor.as_deref(), &Listed(ids))
        .await
        .unwrap();
    assert_eq!(undone, Undo::Cut);
}

/// The first view of a moved chat: a summary, then everything after `through`.
fn first_view(version: u64, through: &str) -> View {
    View::seal(
        version,
        vec![
            Edit::new(
                1,
                EditOp::Insert {
                    at: InsertAt::Start,
                    message: InsertedMessage::new("head", Role::User, vec!["summary".into()]),
                },
            ),
            Edit::new(
                version,
                EditOp::Cut {
                    through: through.into(),
                },
            ),
        ],
    )
}

/// The number a provider starts the chat's next parts above, from the list alone.
fn provider_checkpoint(list: &MoveList2) -> u64 {
    list.messages
        .iter()
        .flat_map(|row| &row.entry.parts)
        .filter_map(|part| part.tag)
        .chain(list.tag_floor)
        .chain([list.sealed_through.tag_checkpoint])
        .max()
        .unwrap()
}

/// The message the translation's marker stands after, or the border's without one.
fn marker_cut(moved: &Output, border: &Border) -> String {
    moved
        .finished
        .cut
        .as_ref()
        .map_or_else(|| border.mid.clone(), |cut| cut.mid.clone())
}

/// Where a destination's first view cuts.
#[derive(Clone, Copy, Debug, PartialEq)]
enum FirstCut {
    /// Where the marker stands, as the provider's own does.
    Marker,
    /// At the border: every message that moved is in use.
    Border,
}

/// The destination of `moved` as a started chat: the staged seed admitted, the provider's
/// first view waiting, and the native messages taken into the index.
async fn destination(
    direction: Direction,
    moved: &Output,
    border: &Border,
    first_cut: FirstCut,
) -> Rig {
    let list = moved.sealed.as_ref().unwrap();
    let through = match first_cut {
        FirstCut::Marker => marker_cut(moved, border),
        FirstCut::Border => border.mid.clone(),
    };
    let view = first_view(1, &through);
    destination_with(direction, moved, border, view, provider_checkpoint(list)).await
}

async fn destination_with(
    direction: Direction,
    moved: &Output,
    border: &Border,
    view: View,
    tag_checkpoint: u64,
) -> Rig {
    let shape = match direction {
        Direction::ToClaude => Shape::ClaudeCode,
        Direction::ToOpenCode => Shape::Opencode2,
        Direction::ToPi => Shape::Pi,
        Direction::ToAntigravity => unreachable!("the rig has no Antigravity host"),
    };
    crate::runner_assembly::use_for_stand_in();
    let mut rig = Rig::new(shape, moved.rows.clone()).await;
    let mut session = rig.runner.session(&rig.key).unwrap().unwrap();
    let lineage = "lin_move_border";
    session.lineage = lineage.into();
    let newest = &moved.sealed.as_ref().unwrap().newest;
    let settled = moved.finished.after_border.as_ref().unwrap();
    let floor = moved.list["tag_floor"].as_u64().unwrap();
    let after = AfterBorder {
        border: border.clone(),
        marker: settled.marker.clone(),
        resumes_above: settled.high.max(floor),
    };
    rig.runner
        .store
        .write(&rig.key, |tx| {
            // The rig's own session goes: a destination's name is unused until its start.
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
                        through: marker_cut(moved, border),
                        checkpoint: settled.checkpoint,
                    },
                    move_in_tag_floor: Some(after.resumes_above),
                    newest: &newest.mid,
                    ordinal: newest.ordinal,
                    numbers: settled.numbers,
                    border: Some(after.clone()),
                    messages: &moved.finished.list.messages.beside().unwrap(),
                    runs: &[],
                },
            )
            .unwrap();
            runner_snapshot::stage_moved_view(
                tx.tx,
                &rig.key,
                crate::moved_view::Waiting {
                    view: view.clone(),
                    tag_checkpoint,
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
    rig.rewrite(|session| {
        assert_eq!(session.lineage, lineage);
        // The generation the rig's intake expects of a line it may append to.
        session.lineage_generation = 100;
    });
    rig.restart();
    rig.host.accepts_markers.store(true, Ordering::Relaxed);
    rig.version = 1;
    rig.index();
    rig
}

pub(super) fn owner_of(rig: &Rig) -> Binding {
    let mut binding = rig.provider.clone();
    binding.role_versions = None;
    binding.principal = owner().principal;
    binding
}

async fn read(rig: &Rig, method: &str, params: Value) -> Result<Value, Refusal> {
    let body = json!({"method": method, "params": params}).to_string();
    Box::pin(rig.runner.dispatch(&owner_of(rig), body.as_bytes()))
        .await
        .map(|reply| serde_json::from_str(&reply).unwrap())
}

pub(super) async fn entries(rig: &Rig, select: Value) -> Result<Value, Refusal> {
    let body = json!({"method": "session.entries",
        "params": {"select": select, "detail": "full"}})
    .to_string();
    let reply = Box::pin(rig.runner.dispatch(&rig.provider, body.as_bytes())).await?;
    let mut page: Value = serde_json::from_str(&reply).unwrap();
    // A page adds token counts. The entries of `whole_transcript`, which the tests compare a
    // page with, have none.
    for entry in page["entries"].as_array_mut().unwrap() {
        entry.as_object_mut().unwrap().remove("reasoning_tokens");
        for part in entry["parts"].as_array_mut().unwrap() {
            part.as_object_mut().unwrap().remove("tokens");
        }
    }
    Ok(page)
}

/// The refusal of a read that needs a message at or below the border. This chat's sealed files
/// aren't on this machine, so nothing below the border can be answered. A page is refused
/// earlier, because its reader didn't say that it takes sealed messages.
fn assert_sealed(case: &str, border: &Border, answer: Result<Value, Refusal>) {
    let refusal = answer
        .err()
        .unwrap_or_else(|| panic!("{case} was answered"));
    let detail = refusal.detail.clone().unwrap_or_default();
    match refusal.code.as_str() {
        "sealed_history_not_requested" => {}
        "sealed_part_unreadable" => assert_eq!(detail["reason"], "missing", "{case}: {refusal:?}"),
        _ => panic!("{case}: {refusal:?}"),
    }
    assert_eq!(detail["through"], border.ordinal, "{case}: {refusal:?}");
}

/// Record a call of the model as its lane does before the tool runs.
pub(super) fn called(rig: &Rig, key: &str, at: u64) {
    let record = ToolCallRecord {
        tool_route: None,
        call_key: key.into(),
        tool_call_id: key.rsplit('/').next().unwrap().into(),
        incarnation: "incarnation".into(),
        provider: "prefrontal-core".into(),
        tool: "peer_send".into(),
        schema_pin: "pin".into(),
        args_digest: "digest".into(),
        args: None,
        execution_mode: None,
        scope: "{}".into(),
        deadline_at: at + 60_000,
        state: CallState::Dispatched,
        outcome: None,
        provider_key: key.into(),
        dispatches: 1,
        withdrawal: None,
        pre_tool: None,
    };
    rig.runner
        .store
        .write(&rig.key, |tx| tx.record_tool_call(&record, at))
        .unwrap();
}

/// One turn at the destination: a prompt, a step with a call and an answer, each step's
/// request going through the runner. Answers how many messages it added.
async fn take_turn(rig: &mut Rig) -> usize {
    let (system, tools) = surface();
    let before = rig.next();
    rig.prompt();
    new_ids(rig, before);
    rig.index();
    rig.step(&system, &tools).await;
    rig.reply();
    new_ids(rig, before);
    rig.index();
    rig.step(&system, &tools).await;
    let n = rig.next();
    rig.push(answer(rig.shape, n, rig.at_ms + 1));
    new_ids(rig, before);
    rig.index();
    rig.next() - before
}

/// The rig names a row by its place, so a destination with enough rows would name a new one
/// like a closed message of the source. Give the rows from `from` on ids no source row has.
pub(super) fn new_ids(rig: &Rig, from: usize) {
    for row in &mut rig.host.rows.lock().unwrap()[from..] {
        *row = serde_json::from_str(&row.to_string().replace("\"msg_0", "\"msg_9")).unwrap();
    }
}

/// Served entries without the token counts that only the answer to a provider carries.
fn without_tokens(mut entries: Value) -> Value {
    for entry in entries.as_array_mut().unwrap() {
        entry.as_object_mut().unwrap().remove("reasoning_tokens");
        for part in entry["parts"].as_array_mut().unwrap() {
            part.as_object_mut().unwrap().remove("tokens");
        }
    }
    entries
}

/// Every read of the destination, against the messages its host holds.
async fn reads_answer_from_the_border(rig: &Rig, border: &Border) {
    let first = border.ordinal + 1;
    rig.runner.fill_numbers_now(&rig.key).await;
    let session = rig.runner.session(&rig.key).unwrap().unwrap();
    let (_, whole, _) = rig
        .runner
        .whole_transcript(&rig.key, &session)
        .await
        .unwrap();
    let last = whole.last().unwrap().ordinal;
    assert_eq!(whole[0].ordinal, first);
    assert_eq!(last - first + 1, rig.next() as u64);
    let lowest = whole
        .iter()
        .find_map(|entry| entry.parts.iter().find_map(|part| part.tag))
        .unwrap();
    assert_eq!(lowest, border.tag_checkpoint + 1);

    // session.entries: the pages from the border on are the whole transcript's entries.
    let mut after = border.ordinal;
    let mut paged = Vec::new();
    loop {
        let page = entries(rig, json!({"by":"after","after_ordinal":after,"limit":7}))
            .await
            .unwrap();
        paged.extend(page["entries"].as_array().unwrap().iter().cloned());
        match page["next_after"].as_u64() {
            Some(next) => after = next,
            None => break,
        }
    }
    assert_eq!(paged.len(), whole.len());
    for (served, entry) in without_tokens(json!(paged))
        .as_array()
        .unwrap()
        .iter()
        .zip(&whole)
    {
        let entry = json!(entry);
        for (member, value) in served.as_object().unwrap() {
            assert_eq!(value, &entry[member], "{member} of {}", entry["ordinal"]);
        }
    }
    let by_mid = entries(rig, json!({"by":"mids","mids":[whole[0].mid]}))
        .await
        .unwrap();
    assert_eq!(without_tokens(by_mid["entries"].clone()), json!([whole[0]]));
    let by_tag = entries(rig, json!({"by":"tags","tags":[lowest]}))
        .await
        .unwrap();
    assert_eq!(by_tag["entries"][0]["mid"], whole[0].mid.as_str());
    for (case, select) in [
        ("entries from the start", json!({"by":"after"})),
        (
            "entries from the border",
            json!({"by":"after","after_ordinal":border.ordinal - 1}),
        ),
        (
            "the border's entry",
            json!({"by":"mids","mids":[whole[0].mid, border.mid]}),
        ),
        (
            "the border's number",
            json!({"by":"tags","tags":[border.tag_checkpoint]}),
        ),
        ("number 1", json!({"by":"tags","tags":[1, lowest]})),
    ] {
        assert_sealed(case, border, entries(rig, select).await);
    }

    // session.read and session.head
    let page = read(rig, "session.read", json!({"from_ordinal":first,"limit":3}))
        .await
        .unwrap();
    let ordinals = |page: &Value| -> Vec<u64> {
        page["messages"]
            .as_array()
            .unwrap()
            .iter()
            .map(|message| message["ordinal"].as_u64().unwrap())
            .collect()
    };
    assert_eq!(ordinals(&page), [first, first + 1, first + 2]);
    let tail = read(rig, "session.read", json!({"limit":2})).await.unwrap();
    assert!(ordinals(&tail).contains(&last), "{tail}");
    let version = session.history_version;
    let after_border = read(
        rig,
        "session.read",
        json!({"after_mid":border.mid,"history_version":version,"limit":1}),
    )
    .await
    .unwrap();
    assert_eq!(ordinals(&after_border), [first]);
    for (case, params) in [
        ("a read from the start", json!({"from_ordinal":0})),
        (
            "a read from the border",
            json!({"from_ordinal":border.ordinal}),
        ),
        (
            "a read after a closed message",
            json!({"after_mid":"msg_closed","history_version":version}),
        ),
    ] {
        assert_sealed(case, border, read(rig, "session.read", params).await);
    }
    let head = read(rig, "session.head", json!({})).await.unwrap();
    // The number of the first message that the model sees after the host's newest marker. A chat
    // whose new host hasn't written one yet says 1, as every chat without a marker.
    let marked = head.get("cut").is_some();
    assert_eq!(
        head["first_ordinal"],
        if marked { first } else { 1 },
        "{head}"
    );
    assert_eq!(head["last_ordinal"], last, "{head}");
    let head: cortexkit_role_llm_runner::read::HeadMeta = serde_json::from_value(head).unwrap();
    assert!(head.snapshot_consistent(), "{head:?}");

    // session.history goes back to the border and is refused there, never "no more".
    let mut page = read(rig, "session.history", json!({"limit":5}))
        .await
        .unwrap();
    let mut seen = ordinals(&page);
    let refused = loop {
        let older = page["older"]
            .as_str()
            .unwrap_or_else(|| panic!("the history ends before the border: {page}"))
            .to_owned();
        match read(rig, "session.history", json!({"cursor":older,"limit":5})).await {
            Ok(older) => {
                seen.splice(0..0, ordinals(&older));
                page = older;
            }
            refused => break refused,
        }
    };
    assert_sealed("history before the border", border, refused);
    assert_eq!(seen, (first..=last).collect::<Vec<_>>());
    for (case, params) in [
        ("history from the start", json!({"from_ordinal":0})),
        (
            "history from the border",
            json!({"from_ordinal":border.ordinal}),
        ),
        ("history before the first", json!({"before_ordinal":first})),
        ("history before its id", json!({"before_mid":whole[0].mid})),
        ("history from a closed id", json!({"from_mid":border.mid})),
    ] {
        assert_sealed(case, border, read(rig, "session.history", params).await);
    }
    let held = read(
        rig,
        "session.history",
        json!({"from_ordinal":first,"limit":1}),
    )
    .await
    .unwrap();
    assert_eq!(ordinals(&held), [first]);
}

/// The part of the newest prompt, looked up from a call of the reply after it.
async fn tag_reads_answer_from_the_border(rig: &Rig, border: &Border) {
    let session = rig.runner.session(&rig.key).unwrap().unwrap();
    let (_, whole, _) = rig
        .runner
        .whole_transcript(&rig.key, &session)
        .await
        .unwrap();
    let (at, call) = whole
        .iter()
        .enumerate()
        .rev()
        .find_map(|(at, entry)| {
            let part = entry.parts.iter().find(|part| {
                matches!(
                    part.body,
                    cortexkit_role_compaction::part::PartBody::Tool(_)
                )
            })?;
            Some((at, part.id.clone()))
        })
        .unwrap();
    let prompt = &whole[at - 1];
    let tag = prompt.parts[0].tag.unwrap();
    let key = {
        let row = rig
            .host
            .rows
            .lock()
            .unwrap()
            .iter()
            .find(|row| row["id"] == whole[at].mid)
            .unwrap()
            .to_string();
        // OpenCode names a tool part by its position; the key names the call.
        let call = if row.contains(&format!("\"{call}\"")) {
            call
        } else {
            let row: Value = serde_json::from_str(&row).unwrap();
            row["content"][call.parse::<usize>().unwrap()]["id"]
                .as_str()
                .unwrap()
                .to_owned()
        };
        // Pi numbers entries only within one file, so its keys name the session too.
        match rig.shape {
            Shape::Pi => format!("{}/{}/{call}", session.session, whole[at].mid),
            _ => format!("{}/{call}", whole[at].mid),
        }
    };
    called(rig, &key, rig.at_ms + 5);
    for window in [Some("history"), None] {
        let ask = |tag: u64| {
            let mut params = json!({"tag":tag,"call_key":key});
            if let Some(window) = window {
                params["window"] = json!(window);
            }
            params
        };
        let answer = read(rig, "session.read", ask(tag)).await.unwrap();
        assert_eq!(answer["entry"]["mid"], prompt.mid.as_str(), "{window:?}");
        assert_eq!(answer["entry"]["ordinal"], prompt.ordinal, "{window:?}");
        for closed in [1, border.tag_checkpoint] {
            assert_sealed(
                "a closed part number",
                border,
                read(rig, "session.read", ask(closed)).await,
            );
        }
    }
    let foreign = json!({"tag":tag,"call_key":"msg_closed/call_1","window":"history"});
    assert_sealed(
        "a closed message's call",
        border,
        read(rig, "session.read", foreign).await,
    );
}

#[tokio::test]
async fn harness_move_destination_counts_on_from_the_border() {
    let (system, tools) = surface();
    let cuts = [FirstCut::Marker, FirstCut::Border];
    let cases = HOSTED.iter().flat_map(|case| cuts.map(|cut| (case, cut)));
    for ((shape, direction), first_cut) in cases {
        let turn = per_turn(*shape);
        let source = source_of(*shape, chat(*shape, turns(*shape)), 2 * turn).await;
        let border = border(&source, 4 * turn as u64);
        let moved = moved(&source, *direction, Some(&border)).await.unwrap();
        let mut rig = destination(*direction, &moved, &border, first_cut).await;
        let indexed: Vec<Value> = rig
            .runner
            .stored_entry_index(&rig.key)
            .unwrap()
            .iter()
            .map(|entry| json!([entry.ordinal, entry.mid]))
            .collect();
        let listed: Vec<Value> = moved.list["messages"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|row| row["entry"].is_u64())
            .map(|row| json!([row["entry"], row["mid"]]))
            .collect();
        assert_eq!(indexed, listed);

        // Before the first view the chat has no window of its own yet.
        reads_answer_from_the_border(&rig, &border).await;
        let first = rig.step(&system, &tools).await;
        assert_eq!(first.view_version, Some(1), "the moved view is installed");
        let session = rig.runner.session(&rig.key).unwrap().unwrap();
        let (_, in_use, _) = rig
            .runner
            .compaction_transcript(&rig.key, &session)
            .await
            .unwrap();
        let shown: Vec<u64> = in_use.iter().map(|entry| entry.ordinal).collect();
        let last = listed.last().unwrap()[0].as_u64().unwrap();
        let from = match first_cut {
            FirstCut::Marker => {
                let cut = json!(marker_cut(&moved, &border));
                let at = listed.iter().find(|row| row[1] == cut).unwrap();
                at[0].as_u64().unwrap() + 1
            }
            FirstCut::Border => border.ordinal + 1,
        };
        assert_eq!(shown, (from..=last).collect::<Vec<_>>(), "{first_cut:?}");
        let cut = rig.runner.compaction_cut(&rig.key).unwrap().unwrap();
        assert_eq!(
            rig.runner.is_border(&rig.key, &cut).unwrap(),
            first_cut == FirstCut::Border
        );
        reads_answer_from_the_border(&rig, &border).await;

        take_turn(&mut rig).await;
        let (_, whole, _) = rig
            .runner
            .whole_transcript(&rig.key, &session)
            .await
            .unwrap();
        let next = whole
            .iter()
            .filter(|entry| entry.ordinal > last)
            .find_map(|entry| entry.parts.iter().find_map(|part| part.tag));
        let given = provider_checkpoint(moved.sealed.as_ref().unwrap());
        assert_eq!(next, Some(given + 1), "numbers that were given stay used");
        reads_answer_from_the_border(&rig, &border).await;
        tag_reads_answer_from_the_border(&rig, &border).await;
        rig.restart();
        let added = take_turn(&mut rig).await;
        reads_answer_from_the_border(&rig, &border).await;
        undo(&rig, added).await;
        rig.step(&system, &tools).await;
        reads_answer_from_the_border(&rig, &border).await;

        // The provider cuts further on, and the runner asks the host for the marker.
        rig.hand_over(1).await;
        let step = rig.step(&system, &tools).await;
        assert_eq!(step.view_version, Some(rig.version));
        rig.notice_pass().await;
        assert!(
            !rig.host.marker_asks.lock().unwrap().is_empty(),
            "no marker was asked for"
        );
        let marker = rig.stored().views.marker.clone().unwrap();
        let session = rig.runner.session(&rig.key).unwrap().unwrap();
        let (_, whole, _) = rig
            .runner
            .whole_transcript(&rig.key, &session)
            .await
            .unwrap();
        let highest = whole
            .iter()
            .take_while(|entry| entry.mid != marker.through)
            .chain(whole.iter().find(|entry| entry.mid == marker.through))
            .flat_map(|entry| entry.parts.iter().filter_map(|part| part.tag))
            .max();
        assert_eq!(Some(marker.checkpoint), highest, "the marker's checkpoint");
        take_turn(&mut rig).await;
        reads_answer_from_the_border(&rig, &border).await;
        tag_reads_answer_from_the_border(&rig, &border).await;
    }
}

#[tokio::test]
async fn harness_move_destination_refuses_an_undo_past_the_border() {
    let (system, tools) = surface();
    let cuts = [FirstCut::Marker, FirstCut::Border];
    let cases = HOSTED.iter().flat_map(|case| cuts.map(|cut| (case, cut)));
    for ((shape, direction), first_cut) in cases {
        let turn = per_turn(*shape);
        let source = source_of(*shape, chat(*shape, turns(*shape)), 2 * turn).await;
        let border = border(&source, 4 * turn as u64);
        let moved = moved(&source, *direction, Some(&border)).await.unwrap();
        let mut rig = destination(*direction, &moved, &border, first_cut).await;
        rig.step(&system, &tools).await;
        let all = rig.next();
        undo(&rig, all).await;
        let refusal = rig.try_step(&system, &tools).await.unwrap_err();
        assert_eq!(refusal.code, "undo_past_sealed", "{refusal:?}");
        assert_eq!(refusal.detail, Some(json!({"through": border.ordinal})));
        for method in ["session.read", "session.history"] {
            assert_sealed(method, &border, read(&rig, method, json!({})).await);
        }
        // Whatever the host stores next takes a number of its own, never a sealed one's.
        rig.prompt();
        rig.index();
        let stored = rig.runner.stored_entry_index(&rig.key).unwrap();
        assert_eq!(stored[0].ordinal, border.ordinal + 1);
    }
}

/// One test at a time counts database steps: the count is the process's.
pub(super) static COUNTING: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
pub(super) static STEPS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
static SEEN: std::sync::Mutex<BTreeMap<String, u64>> = std::sync::Mutex::new(BTreeMap::new());

/// The store at `path`, whose reads count their database instructions in [`STEPS`].
pub(super) fn counted_store(path: &std::path::Path) -> Arc<cortexkit_store::SqliteStore> {
    use rusqlite::trace::{TraceEvent, TraceEventCodes};
    let descriptor =
        serde_json::from_value(thalamus_harness_runner::tests::ack(path).storage.unwrap()).unwrap();
    let store = Arc::new(cortexkit_store::open_sqlite(&descriptor).unwrap());
    SEEN.lock().unwrap().clear();
    store
        .set_reader_init(|conn| {
            conn.trace_v2(
                TraceEventCodes::SQLITE_TRACE_PROFILE,
                Some(|event: TraceEvent<'_>| {
                    if let TraceEvent::Profile(statement, _) = event {
                        // A kept statement counts on over all its runs.
                        let steps = statement.get_status(rusqlite::StatementStatus::VmStep);
                        let steps = u64::try_from(steps).unwrap();
                        let mut seen = SEEN.lock().unwrap();
                        let before = seen.insert(statement.sql().into_owned(), steps);
                        let own = before.and_then(|before| steps.checked_sub(before));
                        STEPS.fetch_add(own.unwrap_or(steps), Ordering::Relaxed);
                    }
                }),
            )
        })
        .unwrap();
    store
}

/// A chat with `closed` messages before the 40 in use, counted without its fixture: the
/// database instructions the reads of a move after the border took, and the bodies read.
async fn cost(closed: u64) -> (u64, usize, Value) {
    let shape = Shape::ClaudeCode;
    let turn = per_turn(shape);
    let rows = chat(shape, turns(shape));
    let mut rig = source_rig(shape, rows.clone()).await;
    let lineage = crate::runner::lineage::lineage_id(&rig.key, 100);
    rig.rewrite(|session| {
        session.lineage_generation = 100;
        session.lineage.clone_from(&lineage);
    });
    rig.runner
        .store
        .write(&rig.key, |tx| {
            tx.create_lineage(&lineage)?;
            let args = rusqlite::params![rig.key, lineage, closed as i64];
            let series = "WITH RECURSIVE n(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM n WHERE n<?3)";
            tx.tx.execute(
                &format!(
                    "INSERT INTO harness_runner_entry(session_ref,lineage,ordinal,mid,written_at,role,
                        origin,host_semantic_digest,entry_digest,tag_rendered,raw_bytes)
                     {series} SELECT ?1,?2,n,printf('closed_%08d',n),1,'user','host','d','d',0,1 FROM n"
                ),
                args,
            )?;
            for insert in [
                "INSERT INTO harness_runner_message_index {s} SELECT ?1,printf('closed_%08d',n),n,1 FROM n WHERE ?2=?2",
                "INSERT INTO harness_runner_message_numbers {s} SELECT ?1,n,printf('closed_%08d',n),n,n FROM n WHERE ?2=?2",
                "UPDATE harness_runner_lineage SET entry_count=?3+1,host_count=?3,projection_through=?3+1,
                    last_mid=printf('closed_%08d',?3) WHERE session_ref=?1 AND lineage=?2",
                "UPDATE harness_runner_window SET row_count=?3 WHERE session_ref=?1 AND lineage=?2",
            ] {
                tx.tx.execute(&insert.replace("{s}", series), args)?;
            }
            Ok(())
        })
        .unwrap();
    rig.index();
    make_movable(&rig);
    // The applied view, as the provider's last one left it.
    let mut stored = rig.stored();
    Arc::make_mut(&mut stored.views).applied = Some(View::seal(
        1,
        vec![Edit::new(
            1,
            EditOp::Cut {
                through: rows[rows.len() - 2 * turn - 1]["id"]
                    .as_str()
                    .unwrap()
                    .into(),
            },
        )],
    ));
    rig.compaction()
        .sessions
        .store_for_test()
        .put(&rig.key, &stored)
        .unwrap();
    rig.version = 1;

    let folder = crate::tests::module_data_dir();
    let copy = folder.path().join("store.db");
    rig.copy_store(&copy);
    let store = counted_store(&copy);
    let high_water = crate::high_water::open(store.clone(), &copy).unwrap();
    let ledger = thalamus_harness::ledger::Ledger::open(
        store.clone(),
        thalamus_harness::ledger::HoldLimit(60_000),
    )
    .unwrap();
    let runner = <crate::runner::Runner as crate::RunnerAssembly>::with_hosts(
        store.clone(),
        high_water,
        Arc::new(std::sync::Mutex::new(ledger)),
        BTreeMap::from([(
            shape.harness().to_owned(),
            rig.host.clone() as Arc<dyn crate::runner::host::Host>,
        )]),
        None,
    )
    .unwrap();
    crate::runner::test_providers::attach_to_runner(
        &runner,
        &store,
        &Arc::new(crate::runner::test_providers::Mc::default()),
    );
    // What Claude Code notes beside its messages comes from its journal, which this chat lacks.
    runner
        .store
        .install_test_reader(&rig.key, Arc::new(NoJournalHostFacts));
    let border = Border::new(closed, format!("closed_{closed:08}"), closed);
    // A kept statement counts its steps over its whole life, also those of the runner's start.
    runner
        .store
        .read(&rig.key, |tx| {
            tx.tx.flush_prepared_statement_cache();
            Ok(())
        })
        .unwrap();
    let bodies = rig.host.messages.load(Ordering::Relaxed);
    STEPS.store(0, Ordering::Relaxed);
    let (finished, _, _) = runner
        .test_translate(
            &rig.key,
            Direction::ToOpenCode,
            &target_model(),
            Some(&border),
            hosts(),
            |_| {},
        )
        .await
        .unwrap();
    (
        STEPS.load(Ordering::Relaxed),
        rig.host.messages.load(Ordering::Relaxed) - bodies,
        serde_json::to_value(&finished.list).unwrap(),
    )
}

#[tokio::test]
async fn harness_move_costs_the_same_whatever_lies_below_the_border() {
    let _counting = COUNTING.lock().await;
    let used = chat(Shape::ClaudeCode, turns(Shape::ClaudeCode)).len();
    let (few, few_bodies, few_list) = cost(2_000).await;
    let (many, many_bodies, many_list) = cost(100_000).await;
    assert!(few > 0, "the reads weren't counted");
    assert_eq!(
        few, many,
        "database steps with 2,000 and 100,000 closed messages"
    );
    assert_eq!((few_bodies, many_bodies), (used + 1, used + 1));
    assert_eq!(few_list["messages"][0]["entry"], 2_001);
    assert_eq!(many_list["messages"][0]["entry"], 100_001);
    let mut many_rows = shifted(many_list["messages"].as_array().unwrap(), 98_000, 0);
    for row in &mut many_rows {
        row["source_entry"] = json!(row["source_entry"].as_u64().unwrap() - 98_000);
    }
    assert_eq!(json!(many_rows), few_list["messages"]);
}

#[path = "list.rs"]
mod list;
#[path = "plain_calls.rs"]
mod plain_calls;
#[path = "runs.rs"]
mod runs;
#[path = "to_pi.rs"]
mod to_pi;
