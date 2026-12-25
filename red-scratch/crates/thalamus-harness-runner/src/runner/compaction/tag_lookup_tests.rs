//! Unrecorded part numbers are resolved against ordinal rows, never a host listing.

use std::time::Duration;

use cortexkit_role_compaction::read::Select;

use super::number_fill_tests::moved_below_a_cut_with;
use super::number_reads_tests::{
    base, entries, far_session, far_session_with, params, read, same_bytes, whole,
};
use super::rig::{mid, Rig, Shape};

fn tags(tags: &[u64]) -> Select {
    Select::Tags {
        tags: tags.to_vec(),
    }
}

async fn filled(shape: Shape) -> Rig {
    let rig = far_session(shape, 180).await;
    rig.runner.number_fills().gate.allow(None);
    rig.runner.fill_numbers_now(&rig.key).await;
    rig
}

async fn equal(rig: &Rig, numbers: &[u64], expected: &[String]) {
    let request = params(tags(numbers), true);
    let expected_answer = whole(rig, &request).await;
    assert_eq!(
        expected_answer["entries"]
            .as_array()
            .unwrap()
            .iter()
            .map(|entry| entry["mid"].as_str().unwrap().to_owned())
            .collect::<Vec<_>>(),
        expected
    );
    let session = rig.runner.session(&rig.key).unwrap().unwrap();
    let (window_entries, window) = rig
        .runner
        .compaction_entries(&rig.key, &session)
        .await
        .unwrap();
    let window = window.unwrap();
    let (answer, cost) = read(rig, &request).await;
    let answer = answer.unwrap();
    assert_eq!(cost.whole, 0, "{cost:?}");
    let window_rows = {
        let rows = rig.host.rows.lock().unwrap();
        rows.len()
            - rows
                .iter()
                .position(|row| row["id"] == window.through)
                .unwrap()
            - 1
    };
    assert!(cost.listed <= window_rows, "{cost:?}");
    assert_eq!(cost.messages, expected.len(), "{cost:?}");
    same_bytes("unrecorded tags", &answer, &expected_answer);
    // Isolate the below-window reader from the caller's ordinary window refresh: it
    // must list nothing, and fetch only the selected messages by id.
    let rows = rig
        .host
        .rows
        .lock()
        .unwrap()
        .iter()
        .cloned()
        .map(std::sync::Arc::new)
        .collect::<Vec<_>>();
    let beside = super::before::Window {
        entries: &window_entries,
        rows: &rows,
        base: &window,
    };
    let before = rig.host.reads();
    let found = rig
        .runner
        .read_before_window(&rig.key, &session, &request, &beside, false)
        .await
        .unwrap();
    let after = rig.host.reads();
    assert_eq!(after.0 - before.0, 0);
    assert_eq!(after.1 - before.1, 0);
    assert_eq!(after.2 - before.2, expected.len());
    assert_eq!(found.messages, expected.len());
}

#[tokio::test]
async fn an_unrecorded_tag_below_the_window_reads_only_its_named_message() {
    let rig = filled(Shape::Opencode2).await;
    assert!(rig.numbers().is_empty());
    equal(&rig, &[3], &[mid(2)]).await;
}

#[tokio::test]
async fn pi_unrecorded_tags_read_only_the_named_messages() {
    let rig = filled(Shape::Pi).await;
    equal(&rig, &[7, 3, 5], &[mid(2), mid(4), mid(6)]).await;
}

#[tokio::test]
async fn claude_code_unrecorded_tags_read_only_the_named_messages() {
    let rig = filled(Shape::ClaudeCode).await;
    equal(&rig, &[7, 3, 5], &[mid(2), mid(4), mid(6)]).await;
}

#[tokio::test]
async fn several_unrecorded_tags_find_each_message_once_in_transcript_order() {
    let rig = filled(Shape::Opencode2).await;
    equal(&rig, &[7, 3, 5, 3], &[mid(2), mid(4), mid(6)]).await;
}

#[tokio::test]
async fn a_tag_lookup_crosses_runs_of_messages_without_numbered_parts() {
    let rig = far_session_with(Shape::Opencode2, 180, |rig| {
        for row in rig.host.rows.lock().unwrap().iter_mut().take(100) {
            row["type"] = serde_json::json!("assistant");
            row.as_object_mut().unwrap().remove("text");
            row["content"] = serde_json::json!([]);
            row["time"]["completed"] = serde_json::json!(2_000);
        }
    })
    .await;
    rig.runner.number_fills().gate.allow(None);
    rig.runner.fill_numbers_now(&rig.key).await;
    let all = entries(&rig).await;
    let first = all
        .iter()
        .find(|entry| entry.parts.iter().any(|part| part.tag == Some(1)))
        .unwrap();
    assert!(first.ordinal > 100);
    equal(&rig, &[1], std::slice::from_ref(&first.mid)).await;
    equal(&rig, &[0], &[]).await;
}

#[tokio::test]
async fn a_tag_lookup_refills_a_row_whose_span_does_not_fit_the_message() {
    let rig = filled(Shape::Opencode2).await;
    let request = params(tags(&[3, 4]), true);
    let expected = whole(&rig, &request).await;
    rig.runner
        .store
        .write(&rig.key, |tx| {
            tx.alter_message_numbers(Some((3, Some((3, 4)))))
        })
        .unwrap();
    let (answer, cost) = read(&rig, &request).await;
    assert_eq!(cost.whole, 0, "{cost:?}");
    assert_eq!(rig.runner.message_numbers_refilled(), 1);
    same_bytes("a tag whose row was refilled", &answer.unwrap(), &expected);
}

#[tokio::test]
async fn a_tag_lookup_waits_for_rows_whose_count_has_not_been_checked() {
    let rig = far_session(Shape::Opencode2, 180).await;
    let cut = base(&rig).ordinal;
    let all = entries(&rig).await;
    let entry = all.iter().find(|entry| entry.ordinal == cut - 6).unwrap();
    let tag = entry.parts.iter().find_map(|part| part.tag).unwrap();
    *rig.runner.number_fills().wait.lock().unwrap() = Some(Duration::from_millis(100));
    rig.runner.number_fills().gate.allow(Some(1));
    rig.runner
        .queue_number_fill(&rig.key, super::number_fill::Priority::Background);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let row = rig
            .runner
            .store
            .read(&rig.key, |tx| tx.message_number_row(entry.ordinal))
            .unwrap();
        if row.is_some() {
            break;
        }
        assert!(tokio::time::Instant::now() < deadline, "fill wrote no row");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(
        !rig.runner
            .store
            .read(&rig.key, |tx| tx.number_fill_state())
            .unwrap()
            .unwrap()
            .checked
    );
    let (answer, cost) = read(&rig, &params(tags(&[tag]), true)).await;
    assert_eq!(
        answer
            .expect_err("unchecked row was served")
            .detail
            .unwrap()["cause"],
        super::INDEX_FILLING
    );
    assert_eq!(cost.whole, 0, "{cost:?}");
    rig.runner.number_fills().gate.allow(None);
    rig.runner.fill_numbers_now(&rig.key).await;
    equal(&rig, &[tag], std::slice::from_ref(&entry.mid)).await;
}

async fn moved(checkpoint: impl FnOnce(u64) -> u64) -> (Rig, u64) {
    let (rig, cut, _) = moved_below_a_cut_with(Shape::Opencode2, checkpoint, false).await;
    rig.runner.number_fills().gate.allow(None);
    rig.runner.fill_numbers_now(&rig.key).await;
    assert!(rig.numbers().is_empty());
    let ordinal = entries(&rig)
        .await
        .into_iter()
        .find(|e| e.mid == mid(cut))
        .unwrap()
        .ordinal;
    (rig, ordinal)
}

#[tokio::test]
async fn an_unrecorded_tag_in_moved_history_keeps_its_positional_number() {
    let (rig, _) = moved(|n| n + 100).await;
    let all = entries(&rig).await;
    let first = &all[0];
    equal(
        &rig,
        &[first.parts[0].tag.unwrap()],
        std::slice::from_ref(&first.mid),
    )
    .await;
}

#[tokio::test]
async fn an_unrecorded_tag_after_the_move_cut_follows_the_provider_checkpoint() {
    let (rig, cut) = moved(|n| n + 100).await;
    let all = entries(&rig).await;
    let first = all.iter().find(|e| e.ordinal > cut).unwrap();
    assert!(first.ordinal < base(&rig).ordinal);
    equal(
        &rig,
        &[first.parts[0].tag.unwrap()],
        std::slice::from_ref(&first.mid),
    )
    .await;
}

#[tokio::test]
async fn an_overlapping_tag_returns_both_messages_even_when_one_was_recorded() {
    let (rig, cut) = moved(|_| 2).await;
    let all = entries(&rig).await;
    let tag = 3;
    let selected: Vec<_> = all
        .iter()
        .filter(|e| e.parts.iter().any(|p| p.tag == Some(tag)))
        .collect();
    assert_eq!(selected.len(), 2);
    assert!(selected[0].ordinal <= cut && selected[1].ordinal > cut);
    rig.compaction()
        .sessions
        .record_numbers(&rig.key, 50, std::slice::from_ref(selected[1]))
        .unwrap();
    equal(
        &rig,
        &[tag],
        &selected.iter().map(|e| e.mid.clone()).collect::<Vec<_>>(),
    )
    .await;
}

#[tokio::test]
async fn a_tag_no_message_carries_returns_an_empty_selection() {
    let (rig, _) = moved(|n| n + 100).await;
    let checkpoint = rig
        .compaction()
        .sessions
        .moved(&rig.key)
        .unwrap()
        .unwrap()
        .checkpoint;
    equal(&rig, &[checkpoint], &[]).await;
}

#[tokio::test]
async fn an_unfilled_tag_waits_then_refuses_index_filling_without_a_whole_read() {
    let rig = far_session(Shape::Opencode2, 180).await;
    let bound = Duration::from_millis(100);
    *rig.runner.number_fills().wait.lock().unwrap() = Some(bound);
    let request = params(tags(&[3]), true);
    let expected = whole(&rig, &request).await;
    let started = std::time::Instant::now();
    let (answer, cost) = read(&rig, &request).await;
    assert!(started.elapsed() >= bound);
    let refusal = answer.expect_err("unfilled numbers were served");
    assert_eq!(refusal.detail.unwrap()["cause"], super::INDEX_FILLING);
    assert_eq!(cost.whole, 0, "{cost:?}");
    assert_eq!(cost.messages, 0, "{cost:?}");
    assert!(cost.listed <= 12, "{cost:?}");
    rig.runner.number_fills().gate.allow(None);
    rig.runner.fill_numbers_now(&rig.key).await;
    let (answer, cost) = read(&rig, &request).await;
    assert_eq!(cost.whole, 0, "{cost:?}");
    same_bytes("tag after fill", &answer.unwrap(), &expected);
}
