//! The background fill of each session's old part numbers (`number_fill`): the messages
//! below a session's cut that have no row get theirs, numbered as the whole session's read
//! numbers them, a batch at a time; a fill stopped halfway resumes where it stopped after a
//! restart; a count that doesn't give the session's first numbered part number 1 marks the
//! session unfillable and deletes what it wrote; a moved session's history is numbered on
//! both sides of the move's cut.

use serde_json::Value;

use crate::runner::compaction::number_fill::Priority;
use crate::runner::compaction::rig::{mid, surface, Rig, Shape};

#[tokio::test]
async fn the_number_fill_reaches_the_import_floor_or_one_on_an_ordinary_session() {
    let shape = Shape::Opencode2;
    let (system, tools) = surface();
    for (floor, first) in [(Some(70), 71), (None, 1)] {
        let mut rig = Rig::new(shape, shape.turns(0, 12, 3, 1_000)).await;
        rig.runner.number_fills().gate.allow(Some(0));
        if let Some(floor) = floor {
            let views = serde_json::json!({"import_tag_floor": floor});
            rig.runner.store.write(&rig.key, |tx| {
                tx.tx.execute(
                    "INSERT INTO runner_compaction_session(session_ref,views,outbox,setup) VALUES(?1,?2,'{\"seq\":0}','{}')",
                    rusqlite::params![rig.key, views.to_string()],
                )
            }).unwrap();
        }
        rig.index();
        let first_mid = mid(0);
        let numbers = || {
            rig.runner
                .store
                .read(&rig.key, |tx| tx.message_numbers(&[&first_mid]))
                .unwrap()
        };
        assert!(
            matches!(numbers()[0], crate::runner::store::message_numbers::Stored::Row(Some((low, _))) if low == first)
        );
        rig.set_up(&system, &tools).await;
        rig.hand_over(12).await;
        rig.step(&system, &tools).await;
        forget_below_the_window(&rig);
        rig.runner.number_fills().gate.allow(None);
        rig.runner.fill_numbers_now(&rig.key).await;
        assert!(fill_state(&rig).unfillable.is_none());
        assert!(rows_are_the_whole_reads(&rig).await > 0);
        let numbers = rig
            .runner
            .store
            .read(&rig.key, |tx| tx.message_numbers(&[&first_mid]))
            .unwrap();
        assert!(
            matches!(numbers[0], crate::runner::store::message_numbers::Stored::Row(Some((low, _))) if low == first)
        );
    }
}

/// The newest row before row `before` that is a model step's own row.
fn step_row(rows: &[Value], before: usize) -> usize {
    (0..before)
        .rev()
        .find(|&n| rows[n]["type"] == "assistant" || rows[n]["message"]["role"] == "assistant")
        .unwrap()
}

/// Hand over a view whose cut is the newest model step's own row before row `before`.
async fn cut_at(rig: &mut Rig, before: usize) -> usize {
    let rows = rig.host.rows.lock().unwrap().clone();
    let cut = step_row(&rows, before);
    rig.hand_over(rows.len() - 1 - cut).await;
    cut
}

/// The index ordinal of the session's window cut.
fn cut_ordinal(rig: &Rig) -> u64 {
    let base = rig
        .compaction()
        .sessions
        .window_base(&rig.key)
        .unwrap()
        .expect("the view's cut starts a window");
    let lineage = rig.runner.session(&rig.key).unwrap().unwrap().lineage;
    rig.runner
        .store
        .read(&rig.key, |tx| tx.entry_ordinal(&lineage, &base.through))
        .unwrap()
        .expect("the index holds the cut")
}

/// Delete the rows of the messages up to and including the session's window cut, as a
/// session taken in before the index held numbers has none there. A moved session has no
/// row for its move's cut message already. Answers the cut's index ordinal.
pub fn forget_below_the_window(rig: &Rig) -> u64 {
    let cut = cut_ordinal(rig);
    let deleted = rig
        .runner
        .store
        .write(&rig.key, |tx| tx.refill_numbers_through(cut))
        .unwrap();
    assert!(
        deleted as u64 + 1 >= cut,
        "{deleted} rows up to the cut at {cut}"
    );
    cut
}

/// A session of `turns` turns under a view that keeps its newest dozen rows, with no rows
/// for the messages up to its cut, and the fill held. Answers the rig and the cut's index
/// ordinal.
pub(super) async fn session_below_a_cut(shape: Shape, turns: usize) -> (Rig, u64) {
    let (system, tools) = surface();
    let mut rig = Rig::new(shape, shape.turns(0, turns, 3, 1_000)).await;
    rig.runner.number_fills().gate.allow(Some(0));
    rig.index();
    rig.set_up(&system, &tools).await;
    rig.hand_over(12).await;
    rig.step(&system, &tools).await;
    let cut = forget_below_the_window(&rig);
    (rig, cut)
}

/// The session's fill state, as stored.
pub fn fill_state(rig: &Rig) -> crate::runner::store::number_fill::FillState {
    rig.runner
        .store
        .read(&rig.key, |tx| tx.number_fill_state())
        .unwrap()
        .expect("the fill stored its state")
}

/// Every message of the session has the row the whole read gives it.
pub async fn rows_are_the_whole_reads(rig: &Rig) -> usize {
    rig.runner
        .numbers_against_the_whole_read(&rig.key)
        .await
        .unwrap_or_else(|why| panic!("the rows aren't the whole read's: {why}"))
}

/// Stopped after two steps, the fill has written the rows of the 128 messages below the
/// cut and stored where it got to. A new runner on the same store (a module restart)
/// takes it up from there: it reads each message below that frontier once and none above
/// it, and every message then has the row the whole read gives it.
async fn the_fill_resumes_at_its_frontier_after_a_restart(shape: Shape) {
    let (mut rig, cut) = session_below_a_cut(shape, 70).await;
    assert!(cut > 3 * 64, "{cut} messages up to the cut");
    rig.runner.number_fills().gate.allow(Some(2));
    rig.runner.queue_number_fill(&rig.key, Priority::Background);
    let expected = cut + 1 - 128;
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(20);
    while rig
        .runner
        .store
        .read(&rig.key, |tx| tx.number_fill_state())
        .unwrap()
        .and_then(|state| state.frontier)
        != Some(expected)
    {
        assert!(
            std::time::Instant::now() < deadline,
            "two steps didn't reach {expected}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    let mut first: Vec<u64> = rig.runner.number_fills().gate.read.lock().unwrap().clone();
    first.sort_unstable();
    assert_eq!(first, (cut - 127..=cut).collect::<Vec<_>>());

    rig.restart();
    rig.runner.fill_numbers_now(&rig.key).await;
    let mut after: Vec<u64> = rig.runner.number_fills().gate.read.lock().unwrap().clone();
    after.sort_unstable();
    assert_eq!(
        after,
        (1..expected).collect::<Vec<_>>(),
        "the restarted fill reads each message below the frontier once"
    );
    let state = fill_state(&rig);
    assert!(state.filled, "{state:?}");
    let compared = rows_are_the_whole_reads(&rig).await;
    println!("{shape:?}: {compared} rows after a fill resumed at {expected}");
}

#[tokio::test]
async fn opencode2_the_fill_resumes_at_its_frontier_after_a_restart() {
    the_fill_resumes_at_its_frontier_after_a_restart(Shape::Opencode2).await;
}

#[tokio::test]
async fn pi_the_fill_resumes_at_its_frontier_after_a_restart() {
    the_fill_resumes_at_its_frontier_after_a_restart(Shape::Pi).await;
}

#[tokio::test]
async fn claude_code_the_fill_resumes_at_its_frontier_after_a_restart() {
    the_fill_resumes_at_its_frontier_after_a_restart(Shape::ClaudeCode).await;
}

/// Every row above the cut numbers its parts 7 higher than the whole read does, so the
/// count down from them would give the session's first numbered part number 8. The fill
/// fixes the history below the window as one stretch with unknown numbers, deletes every
/// row it wrote, completes, and counts the session in the module's health, once.
async fn a_count_that_does_not_reach_number_one_is_unfillable(shape: Shape) {
    let (rig, cut) = session_below_a_cut(shape, 6).await;
    let rows = rig
        .runner
        .store
        .read(&rig.key, |tx| tx.message_number_rows())
        .unwrap();
    rig.runner
        .store
        .write(&rig.key, |tx| {
            for (ordinal, _, numbers) in &rows {
                if let Some((low, high)) = numbers {
                    tx.alter_message_numbers(Some((*ordinal, Some((low + 7, high + 7)))))?;
                }
            }
            Ok(())
        })
        .unwrap();
    rig.runner.number_fills().gate.allow(None);
    rig.runner.fill_numbers_now(&rig.key).await;
    let state = fill_state(&rig);
    assert!(state.filled && state.unfillable.is_none(), "{state:?}");
    let lineage = rig.runner.session(&rig.key).unwrap().unwrap().lineage;
    let stretches = rig
        .runner
        .store
        .read(&rig.key, |tx| tx.numbers_unknown(&lineage))
        .unwrap();
    assert_eq!(stretches.len(), 1, "{stretches:?}");
    assert_eq!(
        (
            stretches[0].last,
            stretches[0].low,
            stretches[0].cause.as_str()
        ),
        (cut, 0, "count_missed"),
        "{stretches:?}"
    );
    let left = rig
        .runner
        .store
        .read(&rig.key, |tx| tx.message_number_rows())
        .unwrap();
    assert!(
        left.iter().all(|(ordinal, ..)| *ordinal > cut),
        "the fill's rows are deleted: {left:?}"
    );
    assert_eq!(left.len(), rows.len());
    assert_eq!(rig.runner.numbers_unfillable(), 1);
    // Asked again, it reads nothing and counts the session no second time.
    rig.runner.fill_numbers_now(&rig.key).await;
    assert_eq!(rig.runner.numbers_unfillable(), 1);
}

#[tokio::test]
async fn opencode2_a_count_that_does_not_reach_number_one_is_unfillable() {
    a_count_that_does_not_reach_number_one_is_unfillable(Shape::Opencode2).await;
}

#[tokio::test]
async fn pi_a_count_that_does_not_reach_number_one_is_unfillable() {
    a_count_that_does_not_reach_number_one_is_unfillable(Shape::Pi).await;
}

#[tokio::test]
async fn claude_code_a_count_that_does_not_reach_number_one_is_unfillable() {
    a_count_that_does_not_reach_number_one_is_unfillable(Shape::ClaudeCode).await;
}

/// A session moved here from another host, its first view cutting at a model step with a
/// checkpoint `above` the positional numbers there, and a later view cutting further on.
/// Its rows up to the later cut are deleted and the fill held. Answers the rig, the
/// move's cut row and the later cut's.
pub(super) async fn moved_below_a_cut(shape: Shape, above: u64) -> (Rig, usize, usize) {
    moved_below_a_cut_with(shape, |positional| positional + above, true).await
}

/// Install an unrecorded moved history with a chosen provider checkpoint, then cut later.
pub(super) async fn moved_below_a_cut_with(
    shape: Shape,
    checkpoint: impl FnOnce(u64) -> u64,
    records: bool,
) -> (Rig, usize, usize) {
    let (system, tools) = surface();
    let mut rig = Rig::new(shape, shape.turns(0, 6, 3, 1_000)).await;
    rig.records = records;
    rig.runner.number_fills().gate.allow(Some(0));
    rig.index();
    rig.step(&system, &tools).await;
    let rows = rig.host.rows.lock().unwrap().clone();
    let moved = step_row(&rows, rows.len());
    let session = rig.runner.session(&rig.key).unwrap().unwrap();
    let (_, entries, _) = rig
        .runner
        .whole_transcript(&rig.key, &session)
        .await
        .unwrap();
    let positional = entries
        .iter()
        .find(|entry| entry.mid == mid(moved))
        .and_then(crate::runner::compaction::tagged)
        .map(|(_, high)| high)
        .unwrap();
    rig.move_in(moved, checkpoint(positional));
    rig.prompt();
    rig.step(&system, &tools).await;
    for _ in 0..3 {
        rig.prompt();
        for _ in 0..3 {
            rig.step(&system, &tools).await;
            rig.reply();
        }
    }
    rig.index();
    let newest = rig.next() - 6;
    let later = cut_at(&mut rig, newest).await;
    rig.step(&system, &tools).await;
    forget_below_the_window(&rig);
    (rig, moved, later)
}

/// The fill numbers a moved session's history on both sides of the move's cut: down from
/// the window to the message after that cut, from one above the provider's checkpoint,
/// and the moved history up from 1 to the cut itself, as the whole read does.
async fn a_moved_session_is_filled_on_both_sides_of_the_moves_cut(shape: Shape) {
    for above in [3, 10_000] {
        let (rig, moved, _) = moved_below_a_cut(shape, above).await;
        rig.runner.number_fills().gate.allow(None);
        rig.runner.fill_numbers_now(&rig.key).await;
        let state = fill_state(&rig);
        assert!(state.filled && state.unfillable.is_none(), "{state:?}");
        let compared = rows_are_the_whole_reads(&rig).await;
        println!(
            "{shape:?}: a moved session (cut at row {moved}, checkpoint {above} above) has {compared} rows"
        );
    }
}

#[tokio::test]
async fn opencode2_a_moved_session_is_filled_on_both_sides_of_the_moves_cut() {
    a_moved_session_is_filled_on_both_sides_of_the_moves_cut(Shape::Opencode2).await;
}

#[tokio::test]
async fn pi_a_moved_session_is_filled_on_both_sides_of_the_moves_cut() {
    a_moved_session_is_filled_on_both_sides_of_the_moves_cut(Shape::Pi).await;
}

#[tokio::test]
async fn claude_code_a_moved_session_is_filled_on_both_sides_of_the_moves_cut() {
    a_moved_session_is_filled_on_both_sides_of_the_moves_cut(Shape::ClaudeCode).await;
}
