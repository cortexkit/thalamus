//! Reads before a session's window number each message from its row in the runner's
//! numbers table (`before`): a page far below the cut of a session whose old messages
//! have no rows and no recorded request numbers waits for the fill and is answered from
//! the page's messages alone, with the whole transcript's bytes and without reading it;
//! the read's host reads are the page's messages and their results' messages and no
//! other; a read arriving before the fill waits for it; a row that doesn't fit its
//! message is caught, deleted and filled again; a session whose count can't be filled
//! is refused by name; a moved session's pages on both sides of the move's cut are the
//! whole transcript's.

use std::time::Duration;

use cortexkit_role_compaction::read::{Detail, Entry, ReadRequest, Select};
use serde_json::Value;

use super::number_fill_tests::moved_below_a_cut;
use super::rig::{mid, surface, Rig, Shape};
use crate::logging::tests::Lines;
use crate::neutral::views::WindowBase;

/// The params of a read selecting `select`, in compact form unless `full`.
pub(super) fn params(select: Select, full: bool) -> Value {
    let detail = if full { Detail::Full } else { Detail::Compact };
    serde_json::to_value(ReadRequest::new(select, detail)).unwrap()
}

pub(super) fn after(after_ordinal: u64, limit: u64) -> Select {
    Select::After {
        after_ordinal: Some(after_ordinal),
        limit: Some(limit),
    }
}

pub(super) fn mids(mids: &[&str]) -> Select {
    Select::Mids {
        mids: mids.iter().map(|mid| (*mid).to_owned()).collect(),
    }
}

/// The session's entries as the whole transcript maps them.
pub(super) async fn entries(rig: &Rig) -> Vec<Entry> {
    let session = rig.runner.session(&rig.key).unwrap().unwrap();
    rig.runner
        .whole_transcript(&rig.key, &session)
        .await
        .unwrap()
        .1
}

/// The answer the whole transcript gives `params`.
pub(super) async fn whole(rig: &Rig, params: &Value) -> Value {
    let session = rig.runner.session(&rig.key).unwrap().unwrap();
    let facts = rig
        .runner
        .compaction_facts(&session)
        .await
        .unwrap()
        .unwrap();
    rig.compaction()
        .sessions
        .serve(
            &rig.key,
            &facts,
            &facts.provider,
            "session.entries",
            params.clone(),
            &entries(rig).await,
            None,
        )
        .await
        .unwrap()
        .expect("the whole transcript answers every read")
}

pub(super) fn same_bytes(label: &str, answer: &Value, whole: &Value) {
    assert_eq!(
        serde_json::to_string(answer).unwrap(),
        serde_json::to_string(whole).unwrap(),
        "{label}: the answer isn't the whole transcript's"
    );
}

/// What a read cost the host: whole-transcript reads, rows listed, messages read by id.
#[derive(Debug)]
pub(super) struct Cost {
    pub whole: usize,
    pub listed: usize,
    pub messages: usize,
}

/// The runner's answer to `params`, and what it cost the host.
pub(super) async fn read(
    rig: &Rig,
    params: &Value,
) -> (Result<Value, crate::runner::Refusal>, Cost) {
    let (whole, listed, messages) = rig.host.reads();
    let answer = rig
        .runner
        .compaction_serve(&rig.provider, "session.entries", params.clone())
        .await;
    let (whole_after, listed_after, messages_after) = rig.host.reads();
    let cost = Cost {
        whole: whole_after - whole,
        listed: listed_after - listed,
        messages: messages_after - messages,
    };
    (answer, cost)
}

/// The session's window base.
pub(super) fn base(rig: &Rig) -> WindowBase {
    rig.compaction()
        .sessions
        .window_base(&rig.key)
        .unwrap()
        .expect("the view's cut starts a window")
}

/// A session of `below` messages and a few more, mostly prompts with a model step every
/// 40 rows, whose requests recorded no part numbers, under a view whose window keeps its
/// newest dozen rows; its rows up to the cut are deleted, as a session taken in before
/// the index held numbers has none there, and the fill is held.
pub(super) async fn far_session(shape: Shape, below: usize) -> Rig {
    far_session_with(shape, below, |_| {}).await
}

/// [`far_session`], with `prepare` run on the rig before its first request.
pub(super) async fn far_session_with(
    shape: Shape,
    below: usize,
    prepare: impl FnOnce(&mut Rig),
) -> Rig {
    let (system, tools) = surface();
    let mut rows = Vec::new();
    while rows.len() < below + 60 {
        let n = rows.len();
        if n % 40 == 39 {
            rows.extend(shape.step(n, 1_000 + n as u64));
        } else {
            rows.extend(shape.prompt(n, 1_000 + n as u64));
        }
    }
    let mut rig = Rig::new(shape, rows).await;
    prepare(&mut rig);
    rig.runner.number_fills().gate.allow(Some(0));
    rig.records = false;
    rig.index();
    rig.set_up(&system, &tools).await;
    rig.hand_over(12).await;
    rig.step(&system, &tools).await;
    assert!(rig.numbers().is_empty(), "a request recorded part numbers");
    let lineage = rig.runner.session(&rig.key).unwrap().unwrap().lineage;
    let through = base(&rig).through;
    let cut = rig
        .runner
        .store
        .read(&rig.key, |tx| tx.entry_ordinal(&lineage, &through))
        .unwrap()
        .unwrap();
    rig.runner
        .store
        .write(&rig.key, |tx| tx.refill_numbers_through(cut))
        .unwrap();
    rig
}

/// A page of five entries 20,000 entries below the cut of a session whose old messages
/// have no rows and no recorded request numbers. The read waits for the fill, which runs
/// first and without its pause, and is answered from the page's six messages alone (the
/// page reads one past its five), byte for byte what the whole transcript gives, without
/// reading or listing the session's transcript.
#[tokio::test(flavor = "current_thread")]
async fn a_page_20000_entries_below_the_cut_is_read_from_its_messages_alone() {
    let rig = far_session(Shape::Opencode2, 20_050).await;
    let base = base(&rig);
    // Filling 20,000 messages in a debug build can take longer than the provider's wait.
    *rig.runner.number_fills().wait.lock().unwrap() = Some(Duration::from_secs(600));
    rig.runner.number_fills().gate.allow(None);
    let page = params(after(base.ordinal - 20_000, 5), false);
    let (lines, guard) = Lines::of(&["whole transcript read"]);
    let started = std::time::Instant::now();
    let (answer, cost) = read(&rig, &page).await;
    let answer = answer.unwrap_or_else(|refusal| panic!("refused: {refusal:?}"));
    let logged = lines.taken();
    drop(guard);
    assert!(
        logged.is_empty(),
        "the read logged a whole transcript read: {logged:?}"
    );
    assert_eq!(cost.whole, 0, "{cost:?}");
    assert_eq!(cost.messages, 6, "{cost:?}");
    assert!(cost.listed <= 12, "{cost:?}");
    assert_eq!(answer["entries"].as_array().unwrap().len(), 5, "{answer}");
    same_bytes(
        "a page 20,000 below the cut",
        &answer,
        &whole(&rig, &page).await,
    );
    println!(
        "a page 20,000 entries below the cut of a {}-entry session: {cost:?}, {} ms with the fill",
        base.ordinal,
        started.elapsed().as_millis()
    );
}

/// Once the fill is done, a page of five entries far below the cut, ending on a model
/// step whose call's result the host stores in the next message (Pi, Claude Code), reads
/// from the host exactly the page's six messages and that next message, and nothing else.
async fn a_page_reads_its_messages_and_their_results_and_no_other(shape: Shape) {
    let rig = far_session(shape, 400).await;
    rig.runner.number_fills().gate.allow(None);
    rig.runner.fill_numbers_now(&rig.key).await;
    let base = base(&rig);
    let all = entries(&rig).await;
    let step = all
        .iter()
        .rfind(|entry| {
            entry.ordinal + 100 < base.ordinal
                && crate::neutral::session::mapped::tool_parts(Some(entry))
                    .next()
                    .is_some()
        })
        .unwrap();
    let page = params(after(step.ordinal - 6, 5), false);
    let (answer, cost) = read(&rig, &page).await;
    let answer = answer.unwrap_or_else(|refusal| panic!("refused: {refusal:?}"));
    let results_apart = usize::from(shape != Shape::Opencode2);
    assert_eq!(cost.whole, 0, "{cost:?}");
    assert_eq!(cost.messages, 6 + results_apart, "{cost:?}");
    same_bytes(
        "a page ending on a step",
        &answer,
        &whole(&rig, &page).await,
    );
}

#[tokio::test]
async fn opencode2_a_page_reads_its_messages_and_their_results_and_no_other() {
    a_page_reads_its_messages_and_their_results_and_no_other(Shape::Opencode2).await;
}

#[tokio::test]
async fn pi_a_page_reads_its_messages_and_their_results_and_no_other() {
    a_page_reads_its_messages_and_their_results_and_no_other(Shape::Pi).await;
}

#[tokio::test]
async fn claude_code_a_page_reads_its_messages_and_their_results_and_no_other() {
    a_page_reads_its_messages_and_their_results_and_no_other(Shape::ClaudeCode).await;
}

/// A read that arrives before the fill has run (nothing below the cut has a row) waits
/// for it, and is answered with the whole transcript's bytes; the fill is then done.
async fn a_read_arriving_first_waits_and_is_answered(shape: Shape) {
    let rig = far_session(shape, 300).await;
    let base = base(&rig);
    let rows = rig
        .runner
        .store
        .read(&rig.key, |tx| tx.message_number_rows())
        .unwrap();
    let lineage = rig.runner.session(&rig.key).unwrap().unwrap().lineage;
    let cut = rig
        .runner
        .store
        .read(&rig.key, |tx| tx.entry_ordinal(&lineage, &base.through))
        .unwrap()
        .unwrap();
    assert!(rows.iter().all(|(ordinal, ..)| *ordinal > cut));
    rig.runner.number_fills().gate.allow(None);
    for (label, select) in [
        ("a page far below the cut", after(10, 5)),
        ("a page across the cut", after(base.ordinal - 3, 6)),
        ("the cut's message", mids(&[&base.through])),
    ] {
        let read_params = params(select, true);
        let (answer, cost) = read(&rig, &read_params).await;
        let answer = answer.unwrap_or_else(|refusal| panic!("{label} refused: {refusal:?}"));
        assert_eq!(cost.whole, 0, "{label}: {cost:?}");
        same_bytes(label, &answer, &whole(&rig, &read_params).await);
    }
    rig.runner.until_number_fill_idle(&rig.key).await;
    rig.runner
        .numbers_against_the_whole_read(&rig.key)
        .await
        .unwrap();
}

#[tokio::test]
async fn opencode2_a_read_arriving_first_waits_and_is_answered() {
    a_read_arriving_first_waits_and_is_answered(Shape::Opencode2).await;
}

#[tokio::test]
async fn pi_a_read_arriving_first_waits_and_is_answered() {
    a_read_arriving_first_waits_and_is_answered(Shape::Pi).await;
}

#[tokio::test]
async fn claude_code_a_read_arriving_first_waits_and_is_answered() {
    a_read_arriving_first_waits_and_is_answered(Shape::ClaudeCode).await;
}

/// A row the fill wrote, made wrong (its span one wider than its message's numbered
/// parts), is caught by the count check of the read that reaches it: its numbers would
/// be served wrong. The rows from it down are deleted, logged and counted, and filled
/// again, and the read waits for them and is answered with the whole transcript's bytes.
async fn a_wrong_row_is_caught_and_filled_again(shape: Shape) {
    let rig = far_session(shape, 300).await;
    rig.runner.number_fills().gate.allow(None);
    rig.runner.fill_numbers_now(&rig.key).await;
    let all = entries(&rig).await;
    let target = all
        .iter()
        .filter(|entry| entry.ordinal > 20 && entry.ordinal < 200)
        .find(|entry| crate::neutral::numbered_parts(entry) == 1)
        .unwrap();
    let lineage = rig.runner.session(&rig.key).unwrap().unwrap().lineage;
    let ordinal = rig
        .runner
        .store
        .read(&rig.key, |tx| tx.entry_ordinal(&lineage, &target.mid))
        .unwrap()
        .unwrap();
    let (low, high) = super::tagged(target).unwrap();
    // A span one wider than the message's parts: the read's count check catches it.
    rig.runner
        .store
        .write(&rig.key, |tx| {
            tx.alter_message_numbers(Some((ordinal, Some((low, high + 1)))))
        })
        .unwrap();
    let page = params(after(target.ordinal - 3, 5), false);
    let (lines, guard) = Lines::of(&[
        "a message's part-number row doesn't fit its parts; the rows from it down are filled again",
    ]);
    let (answer, cost) = read(&rig, &page).await;
    let logged = lines.taken();
    drop(guard);
    let answer = answer.unwrap_or_else(|refusal| panic!("refused: {refusal:?}"));
    assert_eq!(cost.whole, 0, "{cost:?}");
    assert_eq!(logged.len(), 1, "{logged:?}");
    assert_eq!(rig.runner.message_numbers_refilled(), 1);
    same_bytes(
        "a page over a wrong row",
        &answer,
        &whole(&rig, &page).await,
    );
    rig.runner.until_number_fill_idle(&rig.key).await;
    rig.runner
        .numbers_against_the_whole_read(&rig.key)
        .await
        .unwrap();
}

#[tokio::test]
async fn opencode2_a_wrong_row_is_caught_and_filled_again() {
    a_wrong_row_is_caught_and_filled_again(Shape::Opencode2).await;
}

#[tokio::test]
async fn pi_a_wrong_row_is_caught_and_filled_again() {
    a_wrong_row_is_caught_and_filled_again(Shape::Pi).await;
}

#[tokio::test]
async fn claude_code_a_wrong_row_is_caught_and_filled_again() {
    a_wrong_row_is_caught_and_filled_again(Shape::ClaudeCode).await;
}

/// A session whose count down from its window would give its first numbered part 8
/// (every row above its cut 7 too high) is marked unfillable, and a read of its old page
/// is refused by that name, without reading the whole transcript.
async fn an_unfillable_sessions_old_page_is_refused_by_name(shape: Shape) {
    let rig = far_session(shape, 150).await;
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
    let page = params(after(20, 5), false);
    let (answer, cost) = read(&rig, &page).await;
    let refusal = answer.expect_err("an unfillable session's old page is refused");
    assert_eq!(refusal.code, crate::runner::steps::COMPACTION_UNAVAILABLE);
    assert!(
        refusal.message.starts_with("numbers_unfillable"),
        "{refusal:?}"
    );
    assert!(
        refusal.message.contains("would take 8, not 1"),
        "{refusal:?}"
    );
    assert_eq!(cost.whole, 0, "{cost:?}");
    assert_eq!(rig.runner.numbers_unfillable(), 1);
    // Asked again, it is refused the same way, still without the whole transcript.
    let (answer, cost) = read(&rig, &page).await;
    assert!(answer.is_err());
    assert_eq!(cost.whole, 0, "{cost:?}");
}

#[tokio::test]
async fn opencode2_an_unfillable_sessions_old_page_is_refused_by_name() {
    an_unfillable_sessions_old_page_is_refused_by_name(Shape::Opencode2).await;
}

#[tokio::test]
async fn pi_an_unfillable_sessions_old_page_is_refused_by_name() {
    an_unfillable_sessions_old_page_is_refused_by_name(Shape::Pi).await;
}

#[tokio::test]
async fn claude_code_an_unfillable_sessions_old_page_is_refused_by_name() {
    an_unfillable_sessions_old_page_is_refused_by_name(Shape::ClaudeCode).await;
}

/// A moved session with no rows up to its later cut: pages and messages on both sides of
/// the move's cut (its moved history, numbered by position, and the messages after it,
/// numbered from above the provider's checkpoint) are the whole transcript's, read
/// without it.
async fn a_moved_sessions_pages_on_both_sides_of_its_cut_are_the_whole_reads(shape: Shape) {
    for above in [3, 10_000] {
        let (rig, moved, later) = moved_below_a_cut(shape, above).await;
        rig.runner.number_fills().gate.allow(None);
        let all = entries(&rig).await;
        let moved_ordinal = all
            .iter()
            .find(|entry| entry.mid == mid(moved))
            .unwrap()
            .ordinal;
        for (label, select) in [
            ("a page across the move's cut", after(moved_ordinal - 3, 6)),
            ("a page of the moved history", after(2, 4)),
            ("a page after the move's cut", after(moved_ordinal + 1, 4)),
            (
                "both cuts' messages",
                mids(&[&mid(later), &mid(moved), &all[1].mid]),
            ),
        ] {
            let read_params = params(select, true);
            let (answer, cost) = read(&rig, &read_params).await;
            let answer = answer.unwrap_or_else(|refusal| panic!("{label} refused: {refusal:?}"));
            assert_eq!(cost.whole, 0, "{label}: {cost:?}");
            same_bytes(label, &answer, &whole(&rig, &read_params).await);
        }
    }
}

#[tokio::test]
async fn opencode2_a_moved_sessions_pages_on_both_sides_of_its_cut_are_the_whole_reads() {
    a_moved_sessions_pages_on_both_sides_of_its_cut_are_the_whole_reads(Shape::Opencode2).await;
}

#[tokio::test]
async fn pi_a_moved_sessions_pages_on_both_sides_of_its_cut_are_the_whole_reads() {
    a_moved_sessions_pages_on_both_sides_of_its_cut_are_the_whole_reads(Shape::Pi).await;
}

#[tokio::test]
async fn claude_code_a_moved_sessions_pages_on_both_sides_of_its_cut_are_the_whole_reads() {
    a_moved_sessions_pages_on_both_sides_of_its_cut_are_the_whole_reads(Shape::ClaudeCode).await;
}
