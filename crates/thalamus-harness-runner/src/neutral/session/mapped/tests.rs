//! A kept window gives the entries mapping the whole window gives, mapping only what
//! changed. Rows have OpenCode 2's shape (`crate::neutral::opencode2`) and Pi's
//! (`crate::neutral::pi`).

use std::cell::Cell;

use cortexkit_role_compaction::part::Delivered;
use cortexkit_role_compaction::read::{Entry, NoticeOrigin};
use cortexkit_role_compaction::view::AppliedView;
use serde_json::{json, Value};

use super::{MappedWindows, Scope};
use crate::neutral::views::WindowBase;
use crate::neutral::{number, opencode2, pi, Known};

fn user(id: &str, text: &str) -> Value {
    json!({"id": id, "type": "user", "time": {"created": 1}, "text": text})
}

/// A model step with a text and one finished call of `bash`.
fn step(id: &str, text: &str) -> Value {
    json!({"id": id, "type": "assistant", "time": {"created": 2, "completed": 3},
        "content": [
            {"type": "text", "text": text},
            {"type": "tool", "id": "call", "name": "bash",
                "state": {"status": "completed", "input": {"command": "ls"},
                    "content": [{"type": "text", "text": format!("output of {id}")}]}},
        ],
        "tokens": {"input": 10, "output": 5, "cache": {"read": 0, "write": 0}}})
}

fn rows() -> Vec<Value> {
    vec![
        user("m1", "first"),
        step("m2", "looking"),
        json!({"id": "m3", "type": "idle", "time": {"created": 4}}),
        user("m4", "second"),
        step("m5", "done"),
    ]
}

fn scope() -> Scope {
    Scope {
        harness: crate::runner::host::OPENCODE2.into(),
        lineage: "lineage".into(),
        history_version: 1,
        model: Some(("anthropic".into(), "claude".into())),
        base: Some(WindowBase {
            through: "m0".into(),
            ordinal: 7,
            checkpoint: 20,
        }),
        view: Some(AppliedView::new(1, "checksum")),
    }
}

/// The window's entries as mapping it whole gives them.
fn afresh(rows: &[Value], known: &Known) -> Vec<Entry> {
    let mut entries = opencode2::entries(rows, 8, known).unwrap();
    number(20, &mut entries);
    entries
}

/// `rows` as the shared rows a host hands out.
fn shared(rows: &[Value]) -> Vec<crate::runner::store::harness_content::Row> {
    rows.iter().cloned().map(std::sync::Arc::new).collect()
}

/// The window's entries through `kept`, and how many rows were mapped.
fn through(
    kept: &MappedWindows,
    scope: &Scope,
    rows: &[Value],
    known: &Known,
) -> (Vec<Entry>, usize) {
    let mapped = Cell::new(0);
    let entries = kept
        .entries(
            "s1",
            scope,
            &shared(rows),
            scope.base.as_ref().map_or(1, |base| base.ordinal + 1),
            scope.base.as_ref().map_or(0, |base| base.checkpoint),
            |mid, entry| opencode2::inputs(mid, entry, known),
            |index, row, ordinal| {
                mapped.set(mapped.get() + 1);
                opencode2::entry(index, row, ordinal, known)
            },
        )
        .unwrap();
    (entries, mapped.get())
}

#[test]
fn a_window_read_again_maps_only_its_new_rows() {
    let kept = MappedWindows::default();
    let known = Known::default();
    let mut rows = rows();
    let (first, mapped) = through(&kept, &scope(), &rows, &known);
    assert_eq!(first, afresh(&rows, &known));
    assert_eq!(mapped, rows.len());
    rows.push(user("m6", "third"));
    rows.push(step("m7", "again"));
    let (second, mapped) = through(&kept, &scope(), &rows, &known);
    assert_eq!(second, afresh(&rows, &known));
    assert_eq!(mapped, 2, "rows mapped before were mapped again");
}

/// A window goes once it wasn't read for the time given. A read starts that time again.
#[tokio::test(start_paused = true)]
async fn a_window_not_read_for_a_while_is_let_go() {
    let kept = MappedWindows::default();
    let installed = thalamus_harness::memory::installed().unwrap();
    assert!(kept.limits.1 as u64 <= installed / 20);
    let known = Known::default();
    let minutes = |minutes: u64| std::time::Duration::from_secs(60 * minutes);
    through(&kept, &scope(), &rows(), &known);
    tokio::time::advance(minutes(9)).await;
    assert_eq!(through(&kept, &scope(), &rows(), &known).1, 0);
    tokio::time::advance(minutes(9)).await;
    kept.let_go("s1", minutes(10));
    assert_eq!(kept.kept().1, 1);
    tokio::time::advance(minutes(1)).await;
    kept.let_go("s1", minutes(10));
    assert_eq!(kept.kept(), (0, 0));
}

#[test]
fn a_session_start_window_is_not_reused_after_its_first_cut() {
    let kept = MappedWindows::default();
    let known = Known::default();
    let rows = rows();
    let mut scope = scope();
    scope.base = None;
    scope.view = None;
    let (entries, mapped) = through(&kept, &scope, &rows, &known);
    let mut expected = opencode2::entries(&rows, 1, &known).unwrap();
    number(0, &mut expected);
    assert_eq!(entries, expected);
    assert_eq!(mapped, rows.len());
    assert_eq!(through(&kept, &scope, &rows, &known).1, 0);

    scope.base = Some(WindowBase {
        through: "m1".into(),
        ordinal: 1,
        checkpoint: 1,
    });
    let (entries, mapped) = through(&kept, &scope, &rows[1..], &known);
    assert_eq!(entries, expected[1..]);
    assert_eq!(
        mapped,
        rows.len() - 1,
        "the first cut must change the scope"
    );
}

#[test]
fn a_shortened_session_start_window_drops_the_undone_rows() {
    let kept = MappedWindows::default();
    let known = Known::default();
    let rows = rows();
    let mut scope = scope();
    scope.base = None;
    scope.view = None;
    through(&kept, &scope, &rows, &known);
    let (entries, mapped) = through(&kept, &scope, &rows[..2], &known);
    let mut expected = opencode2::entries(&rows[..2], 1, &known).unwrap();
    number(0, &mut expected);
    assert_eq!(entries, expected);
    assert_eq!(mapped, 0, "surviving messages can still be reused");
    assert_eq!(
        kept.kept.lock().unwrap().windows["s1"].by_mid.len(),
        2,
        "undone messages must not remain cached"
    );
    assert_eq!(through(&kept, &scope, &rows, &known).1, rows.len() - 2);

    scope.history_version += 1;
    assert_eq!(through(&kept, &scope, &rows[..2], &known).1, 2);
}

#[test]
fn a_changed_row_is_mapped_again() {
    let kept = MappedWindows::default();
    let known = Known::default();
    let mut rows = rows();
    through(&kept, &scope(), &rows, &known);
    // The same message id, with other text: a host edit, or a revert that gave the id to
    // another message.
    rows[1] = step("m2", "looking elsewhere");
    let (entries, mapped) = through(&kept, &scope(), &rows, &known);
    assert_eq!(entries, afresh(&rows, &known));
    assert_eq!(mapped, 1);
}

#[test]
fn a_changed_fact_about_a_row_maps_it_again() {
    let kept = MappedWindows::default();
    let mut known = Known::default();
    let rows = rows();
    through(&kept, &scope(), &rows, &known);
    known
        .notices
        .insert("m4".into(), NoticeOrigin::new("magic-context"));
    let (entries, mapped) = through(&kept, &scope(), &rows, &known);
    assert_eq!(entries, afresh(&rows, &known));
    assert_eq!(mapped, 1, "the notice's message alone is mapped again");
    known
        .generated_under
        .insert("m5".into(), AppliedView::new(2, "other"));
    let (entries, mapped) = through(&kept, &scope(), &rows, &known);
    assert_eq!(entries, afresh(&rows, &known));
    assert_eq!(mapped, 1, "the reply alone is mapped again");
    known.delivered.insert(
        "m2/call".into(),
        vec![Delivered::new("magic-context", "note")],
    );
    let (entries, mapped) = through(&kept, &scope(), &rows, &known);
    assert_eq!(entries, afresh(&rows, &known));
    assert_eq!(mapped, 1, "the call's message alone is mapped again");
}

#[test]
fn entries_whose_numbers_start_elsewhere_now_are_numbered_again() {
    let kept = MappedWindows::default();
    let known = Known::default();
    let mut rows = rows();
    through(&kept, &scope(), &rows, &known);
    // An earlier message now carries one part fewer, so every later number moves down.
    rows[1]["content"].as_array_mut().unwrap().remove(0);
    let (entries, mapped) = through(&kept, &scope(), &rows, &known);
    assert_eq!(entries, afresh(&rows, &known));
    assert_eq!(mapped, 1, "only the changed message is mapped again");
}

/// The part sizes answered with a window's entries are each part's JSON size, as the
/// request's estimate would count it, also for a kept entry whose numbers moved: its
/// numbers are part of its parts, and here one goes from two digits to one.
#[test]
fn part_sizes_are_the_sizes_of_the_parts_as_numbered_now() {
    let kept = MappedWindows::default();
    let known = Known::default();
    let mut rows = rows();
    // Numbered from 7, the second user message's part is 10.
    let read = |rows: &[Value]| {
        let (entries, sizes) = kept
            .entries_sized(
                "s1",
                &scope(),
                &shared(rows),
                8,
                6,
                |mid, entry| opencode2::inputs(mid, entry, &known),
                |index, row, ordinal| opencode2::entry(index, row, ordinal, &known),
            )
            .unwrap();
        assert!(sizes.cover(&entries));
        for (index, entry) in entries.iter().enumerate() {
            let counted: Vec<usize> = entry
                .parts
                .iter()
                .map(crate::neutral::plan::encoded)
                .collect();
            assert_eq!(sizes.of(index), counted.as_slice(), "{}", entry.mid);
        }
        entries
    };
    let first = read(&rows);
    assert_eq!(first[2].mid, "m4");
    assert_eq!(first[2].parts[0].tag, Some(10));
    // The first step loses a part: the user message after it is numbered 9 now, and is
    // taken from what was kept.
    rows[1]["content"].as_array_mut().unwrap().remove(0);
    let second = read(&rows);
    assert_eq!(second[2].parts[0].tag, Some(9));
}

#[test]
fn a_window_read_another_way_reuses_nothing() {
    let kept = MappedWindows::default();
    let known = Known::default();
    let rows = rows();
    through(&kept, &scope(), &rows, &known);
    let changes: [fn(&mut Scope); 5] = [
        |scope| scope.history_version += 1,
        |scope| scope.lineage = "replaced".into(),
        |scope| scope.model = Some(("openai".into(), "gpt".into())),
        |scope| scope.view = Some(AppliedView::new(2, "next")),
        |scope| scope.base.as_mut().unwrap().through = "m00".into(),
    ];
    for change in changes {
        let mut other = scope();
        change(&mut other);
        let (_, mapped) = through(&kept, &other, &rows, &known);
        assert_eq!(mapped, rows.len(), "{other:?}");
        // Back to the first reading, which the other one replaced.
        let (_, mapped) = through(&kept, &scope(), &rows, &known);
        assert_eq!(mapped, rows.len());
    }
    kept.forget("s1");
    assert_eq!(kept.kept(), (0, 0));
}

#[test]
fn kept_windows_stay_within_their_bounds() {
    let known = Known::default();
    let rows = rows();
    let bytes: usize = rows
        .iter()
        .map(|row| 2 * super::approximate_bytes(row))
        .sum();
    // Nothing fits, so the whole window must be mapped afresh each time.
    let small = MappedWindows::with_limits(1, bytes * 10);
    through(&small, &scope(), &rows, &known);
    assert_eq!(small.kept(), (0, 0));
    let (_, mapped) = through(&small, &scope(), &rows, &known);
    assert_eq!(mapped, rows.len());
    // One byte over budget must not evict the entire window. Both limits
    // apply even if the machine can keep less than one session's allowance.
    for (session, total) in [(bytes - 1, bytes * 10), (bytes, bytes - 1)] {
        let partial = MappedWindows::with_limits(session, total);
        let expected = bytes - 2 * super::approximate_bytes(rows.last().unwrap());
        for count in [rows.len(), 1] {
            let (entries, mapped) = through(&partial, &scope(), &rows, &known);
            assert_eq!(entries, afresh(&rows, &known));
            assert_eq!(partial.kept(), (expected, 1));
            assert_eq!(mapped, count);
        }
    }
    // Two sessions' windows fit together, a third's pushes out the one read longest ago.
    let kept = MappedWindows::with_limits(bytes, bytes * 2);
    for session in ["a", "b", "c"] {
        kept.entries(
            session,
            &scope(),
            &shared(&rows),
            8,
            20,
            |mid, entry| opencode2::inputs(mid, entry, &known),
            |index, row, ordinal| opencode2::entry(index, row, ordinal, &known),
        )
        .unwrap();
    }
    assert_eq!(kept.kept(), (bytes * 2, 2));
    let windows = kept.kept.lock().unwrap();
    assert!(
        !windows.windows.contains_key("a"),
        "the oldest window stayed"
    );
}

#[test]
fn an_uncached_edit_renumbers_later_kept_entries() {
    let mut rows = rows();
    rows[1] = step("m2", &"x".repeat(32_000));
    let kept = MappedWindows::with_limits(16_000, 32_000);
    let known = Known::default();
    through(&kept, &scope(), &rows, &known);
    rows[1]["content"].as_array_mut().unwrap().remove(0);
    let (entries, mapped) = through(&kept, &scope(), &rows, &known);
    assert_eq!(entries, afresh(&rows, &known));
    assert_eq!(mapped, 1);
}

/// A Pi row at second `at`.
fn pi_row(id: &str, at: u32, message: Value) -> Value {
    json!({"type": "message", "id": id, "parentId": null,
        "timestamp": format!("2026-11-05T10:00:{at:02}.000Z"), "message": message})
}

/// Pi stores a tool's result in a row of its own after the call: the call's entry is
/// mapped again when its result arrives, though its own row didn't change.
#[test]
fn a_pi_call_is_mapped_again_when_its_result_arrives() {
    let kept = MappedWindows::with_limits(16_000, 32_000);
    let known = Known::default();
    let mut rows = vec![
        pi_row(
            "e1",
            1,
            json!({"role": "user", "content": [{"type": "text", "text": "go"}]}),
        ),
        pi_row(
            "e2",
            2,
            json!({"role": "assistant", "stopReason": "toolUse", "content": [
                {"type": "toolCall", "id": "call_1", "name": "bash", "arguments": {"command": "ls"}}]}),
        ),
    ];
    let read = |rows: &[Value]| {
        let results = pi::results(rows);
        let mapped = Cell::new(0);
        let entries = kept
            .entries(
                "s1",
                &scope(),
                &shared(rows),
                8,
                20,
                |mid, entry| pi::inputs(mid, entry, &known, &results),
                |index, row, ordinal| {
                    mapped.set(mapped.get() + 1);
                    pi::entry(index, row, ordinal, &known, &results)
                },
            )
            .unwrap();
        let mut whole = pi::entries(rows, 8, &known).unwrap();
        number(20, &mut whole);
        assert_eq!(entries, whole);
        mapped.get()
    };
    assert_eq!(read(&rows), 2);
    rows.push(pi_row(
        "e3",
        3,
        json!({"role": "toolResult", "toolCallId": "call_1", "toolName": "bash",
            "content": [{"type": "text", "text": "a.txt"}], "isError": false}),
    ));
    assert_eq!(read(&rows), 2, "the call and its result are mapped");
    assert_eq!(read(&rows), 0);
    // The small call row also keeps the large result as an input. Neither
    // fits in the cache, but the preceding user message still does.
    rows[2]["message"]["content"][0]["text"] = json!("x".repeat(16_000));
    assert_eq!(read(&rows), 2);
    assert_eq!(kept.kept(), (2 * super::approximate_bytes(&rows[0]), 1));
}

/// A call Pi will never answer takes Pi's `No result provided` once a user row follows
/// it: the call's entry is mapped again when that row arrives, though neither its own row
/// nor anything else it read changed.
#[test]
fn a_pi_call_is_mapped_again_when_a_row_closes_it_without_a_result() {
    use cortexkit_role_compaction::part::{PartBody, ToolStatus};
    let kept = MappedWindows::default();
    let known = Known::default();
    let mut rows = vec![
        pi_row(
            "e1",
            1,
            json!({"role": "user", "content": [{"type": "text", "text": "go"}]}),
        ),
        pi_row(
            "e2",
            2,
            json!({"role": "assistant", "stopReason": "toolUse", "content": [
                {"type": "toolCall", "id": "call_1", "name": "bash", "arguments": {"command": "ls"}}]}),
        ),
    ];
    let read = |rows: &[Value]| {
        let results = pi::results(rows);
        let mapped = Cell::new(0);
        let entries = kept
            .entries(
                "s1",
                &scope(),
                &shared(rows),
                8,
                20,
                |mid, entry| pi::inputs(mid, entry, &known, &results),
                |index, row, ordinal| {
                    mapped.set(mapped.get() + 1);
                    pi::entry(index, row, ordinal, &known, &results)
                },
            )
            .unwrap();
        let mut whole = pi::entries(rows, 8, &known).unwrap();
        number(20, &mut whole);
        assert_eq!(entries, whole);
        let PartBody::Tool(call) = &entries[1].parts[0].body else {
            panic!("{:?}", entries[1]);
        };
        (call.status.clone(), call.output.clone(), mapped.get())
    };
    assert_eq!(read(&rows), (ToolStatus::Running, None, 2));
    rows.push(pi_row(
        "e3",
        3,
        json!({"role": "user", "content": [{"type": "text", "text": "never mind"}]}),
    ));
    assert_eq!(
        read(&rows),
        (ToolStatus::Error, Some("No result provided".into()), 2),
        "the call and the closing row are mapped"
    );
    assert_eq!(read(&rows).2, 0);
}
