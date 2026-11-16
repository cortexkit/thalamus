//! A request built from the entries kept from the session's previous request is the
//! request built afresh. Two sessions are taken through the same history in lockstep,
//! one with its runner keeping entries between requests, the other building each
//! request afresh, as the runner did before entries were kept: every step's plan must
//! be the same bytes, and the state each step stores the same, through a multi-step
//! turn, a send riding an earlier result, a message changed in place, reverts, a new
//! view and a model change.

use serde_json::Value;

use super::rig::{surface, Rig, Shape};

#[test]
fn a_view_edit_before_its_own_cut_is_accepted_and_ignored() {
    use cortexkit_role_compaction::rules::{EditCost, ProviderRules, SignedParts};
    use cortexkit_role_compaction::view::{Edit, EditOp, View};

    let rows = Shape::Opencode2.turns(0, 3, 1, 1_000);
    let entries = crate::neutral::opencode2::entries(&rows, 1, &Default::default()).unwrap();
    let view = View::seal(
        1,
        vec![
            Edit::new(
                1,
                EditOp::Cut {
                    through: entries[3].mid.clone(),
                },
            ),
            Edit::new(
                1,
                EditOp::Drop {
                    mid: entries[0].mid.clone(),
                    part: None,
                },
            ),
        ],
    );
    let result = cortexkit_compaction_view::render::plan_view(
        &entries,
        &view,
        &ProviderRules::new(SignedParts::None, EditCost::Suffix),
        cortexkit_compaction_view::rules::Floor::none(),
    );
    let cut_only = View::seal(
        1,
        vec![Edit::new(
            1,
            EditOp::Cut {
                through: entries[3].mid.clone(),
            },
        )],
    );
    assert_eq!(
        result.unwrap(),
        cortexkit_compaction_view::render::plan_view(
            &entries,
            &cut_only,
            &ProviderRules::new(SignedParts::None, EditCost::Suffix),
            cortexkit_compaction_view::rules::Floor::none()
        )
        .unwrap()
    );
}

/// The two sessions, and the system text and tools their requests are handed.
struct Pair {
    kept: Rig,
    afresh: Rig,
    system: String,
    tools: String,
    /// How many kept rows the last step compared whole with the rows it read, rather than
    /// knowing them by their shared pointer.
    compared: usize,
}

impl Pair {
    async fn new(shape: Shape, rows: Vec<Value>) -> Self {
        let kept = Rig::new(shape, rows.clone()).await;
        let afresh = Rig::new(shape, rows).await;
        afresh.compaction().sessions.build_afresh();
        let (system, tools) = surface();
        Self {
            kept,
            afresh,
            system,
            tools,
            compared: 0,
        }
    }

    fn each(&mut self, change: impl Fn(&mut Rig)) {
        change(&mut self.kept);
        change(&mut self.afresh);
    }

    /// Change both hosts' transcripts alike.
    fn edit(&self, change: impl Fn(&mut Vec<Value>)) {
        change(&mut self.kept.host.rows.lock().unwrap());
        change(&mut self.afresh.host.rows.lock().unwrap());
    }

    async fn hand_over(&mut self, kept: usize) {
        self.kept.hand_over(kept).await;
        self.afresh.hand_over(kept).await;
    }

    /// One model step of each session, and everything it built compared. Answers how
    /// many rows the session that keeps entries mapped for the step.
    async fn step(&mut self, label: &str) -> usize {
        let mapped = self.kept.compaction().sessions.mapped().maps();
        let compared = self.kept.compaction().sessions.mapped().compares();
        let kept = self.kept.step(&self.system, &self.tools).await;
        let mapped = self.kept.compaction().sessions.mapped().maps() - mapped;
        self.compared = self.kept.compaction().sessions.mapped().compares() - compared;
        let afresh = self.afresh.step(&self.system, &self.tools).await;
        assert_eq!(
            serde_json::to_string(&kept.plan).unwrap(),
            serde_json::to_string(&afresh.plan).unwrap(),
            "{label}: the plans differ"
        );
        assert_eq!(kept, afresh, "{label}: the steps differ");
        assert_eq!(
            self.kept.stored(),
            self.afresh.stored(),
            "{label}: the stored states differ"
        );
        assert_eq!(
            self.kept.numbers(),
            self.afresh.numbers(),
            "{label}: the part numbers differ"
        );
        let (kept, afresh) = (self.entries().await, Self::entries_of(&self.afresh).await);
        assert_eq!(kept, afresh, "{label}: the window's entries differ");
        mapped
    }

    async fn entries(&self) -> Vec<cortexkit_role_compaction::read::Entry> {
        Self::entries_of(&self.kept).await
    }

    /// The entries the session's window maps to now.
    async fn entries_of(rig: &Rig) -> Vec<cortexkit_role_compaction::read::Entry> {
        let session = rig.runner.session(&rig.key).unwrap().unwrap();
        rig.runner
            .compaction_transcript(&rig.key, &session)
            .await
            .unwrap()
            .1
    }
}

/// Append to the first text the row carries.
fn edit_text(value: &mut Value) -> bool {
    match value {
        Value::Object(fields) => {
            if let Some(Value::String(text)) = fields.get_mut("text") {
                text.push_str(" (edited)");
                return true;
            }
            fields.values_mut().any(edit_text)
        }
        Value::Array(items) => items.iter_mut().any(edit_text),
        _ => false,
    }
}

/// The number of the newest row before `before` that is a model step's own row.
fn step_row(rows: &[Value], before: usize) -> usize {
    (0..before)
        .rev()
        .find(|&n| rows[n]["type"] == "assistant" || rows[n]["message"]["role"] == "assistant")
        .unwrap()
}

async fn plans_from_kept_entries_are_the_plans_built_afresh(shape: Shape) {
    let rows = shape.turns(0, 6, 3, 1_000);
    let mut pair = Pair::new(shape, rows).await;
    pair.step("setup").await;
    pair.hand_over(12).await;
    pair.step("the first view applies").await;
    pair.step("the first read of the window").await;
    assert!(
        pair.kept.compaction().sessions.mapped().kept().1 == 1,
        "the window wasn't kept"
    );

    // A turn of several model steps, each adding the step before's reply: each request
    // after the first maps only the reply's rows.
    let per_step = shape.step(0, 0).len();
    pair.each(|rig| rig.prompt());
    for step in 0..4 {
        let mapped = pair.step(&format!("step {step} of a turn")).await;
        assert_eq!(mapped, if step == 0 { 1 } else { per_step }, "step {step}");
        pair.each(|rig| rig.reply());
    }
    pair.step("the turn's last step").await;

    // A send rides the result of a call an earlier request already sent.
    let rows = pair.kept.host.rows.lock().unwrap().clone();
    let carrier = step_row(&rows, step_row(&rows, rows.len()));
    pair.each(|rig| rig.land_send("ride_1", carrier));
    pair.step("a send rides an earlier result").await;

    // An earlier message of the window changes in place, keeping its id.
    pair.edit(|rows| {
        let at = rows.len() - 6;
        assert!(edit_text(&mut rows[at]));
    });
    pair.step("a message changed in place").await;

    // A revert on the same history line: the newest messages go, and new ones take
    // their ids with other content.
    pair.edit(|rows| {
        let from = rows.len() - 4;
        rows.truncate(from);
        rows.extend(shape.prompt(from, 99_000_000));
    });
    pair.step("a revert that reuses message ids").await;

    // A revert onto a new history line, as the runner records one.
    pair.each(|rig| {
        let key = rig.key.clone();
        rig.rewrite(|session| {
            session.lineage_generation = 2;
            session.lineage = crate::runner::lineage::lineage_id(&key, 2);
        })
    });
    pair.edit(|rows| rows.truncate(rows.len() - 1));
    pair.step("a revert onto a new history line").await;

    // A new view moves the cut.
    pair.each(|rig| rig.reply());
    pair.hand_over(8).await;
    pair.step("the second view applies").await;
    pair.step("the first read of the second window").await;

    // Another model.
    pair.each(|rig| {
        rig.rewrite(|session| {
            session.host_model = Some(crate::management::OpenModel {
                provider: "anthropic".into(),
                id: "claude-sonnet-5".into(),
            })
        })
    });
    pair.each(|rig| rig.prompt());
    pair.step("another model").await;
    pair.each(|rig| rig.reply());
    let mapped = pair.step("another model's second step").await;
    assert_eq!(mapped, per_step, "rows mapped before were mapped again");
}

#[tokio::test]
async fn opencode2_plans_from_kept_entries_are_the_plans_built_afresh() {
    plans_from_kept_entries_are_the_plans_built_afresh(Shape::Opencode2).await;
}

#[tokio::test]
async fn pi_plans_from_kept_entries_are_the_plans_built_afresh() {
    plans_from_kept_entries_are_the_plans_built_afresh(Shape::Pi).await;
}

/// Before any cut, mapping afresh uses the same `map_rows(..., None)` and missing
/// cached sizes as the whole-transcript path. Compare its requests and provider bodies
/// with the kept window, including the numbers and checksums a whole read gives pages.
async fn a_no_cut_session_uses_the_window_without_changing_answers(shape: Shape) {
    use std::sync::atomic::Ordering;

    use super::number_reads_tests::{after, mids, params, same_bytes, whole};
    use super::rig::mid;
    use crate::logging::tests::Lines;

    let mut pair = Pair::new(shape, shape.turns(0, 3, 2, 1_000)).await;
    pair.each(|rig| rig.mc.unrecorded.store(false, Ordering::Relaxed));
    let (lines, _guard) = Lines::of(&["whole transcript read"]);
    let mapped = pair.step("before the first cut").await;
    assert_eq!(
        lines.taken().len(),
        0,
        "a never-moved no-cut session must leave the whole-read counter at zero"
    );
    assert_eq!(
        mapped,
        pair.kept.next(),
        "the window mapping path was not taken"
    );
    assert_eq!(pair.kept.compaction().sessions.mapped().kept().1, 1);
    assert_eq!(pair.step("an unchanged no-cut window").await, 0);

    pair.each(|rig| rig.prompt());
    assert_eq!(pair.step("a growing no-cut window").await, 1);
    pair.each(|rig| rig.reply());
    for rig in [&pair.kept, &pair.afresh] {
        rig.runner.compaction_notify(&rig.key).await.unwrap();
    }
    let kept_notices = pair.kept.mc.calls_to("compaction.notice");
    let afresh_notices = pair.afresh.mc.calls_to("compaction.notice");
    assert!(!kept_notices.is_empty(), "no notice was compared");
    same_bytes(
        "notices",
        &serde_json::json!(kept_notices),
        &serde_json::json!(afresh_notices),
    );
    assert_eq!(lines.taken().len(), 0, "steps and notices fell back");

    for select in [
        after(0, 2),
        after(2, 3),
        mids(&[&mid(0), &mid(2)]),
        cortexkit_role_compaction::read::Select::Tags {
            tags: vec![1, 3, 5],
        },
    ] {
        for full in [false, true] {
            let params = params(select.clone(), full);
            let answer = pair
                .kept
                .runner
                .compaction_serve(&pair.kept.provider, "session.entries", params.clone())
                .await
                .unwrap();
            assert_eq!(lines.taken().len(), 0, "a page fell back");
            let expected = whole(&pair.afresh, &params).await;
            same_bytes("no-cut page", &answer, &expected);
        }
    }
}

#[tokio::test]
async fn opencode2_no_cut_session_uses_the_window_without_changing_answers() {
    a_no_cut_session_uses_the_window_without_changing_answers(Shape::Opencode2).await;
}

#[tokio::test]
async fn pi_no_cut_session_uses_the_window_without_changing_answers() {
    a_no_cut_session_uses_the_window_without_changing_answers(Shape::Pi).await;
}

#[tokio::test]
async fn claude_code_no_cut_session_uses_the_window_without_changing_answers() {
    a_no_cut_session_uses_the_window_without_changing_answers(Shape::ClaudeCode).await;
}

/// A moved session left with no view reads after its move's cut, numbered above its
/// provider's checkpoint, never from its start; one whose move's cut is gone (an undo
/// reached behind it) is refused rather than read from its start.
#[tokio::test]
async fn a_moved_session_without_a_view_reads_after_its_move_and_never_from_its_start() {
    use std::sync::Arc;

    use super::rig::mid;

    let mut rig = Rig::new(Shape::Opencode2, Shape::Opencode2.turns(0, 2, 1, 1_000)).await;
    rig.index();
    let through = rig.host.rows.lock().unwrap()[1]["id"]
        .as_str()
        .unwrap()
        .to_owned();
    for (cut, gone) in [(through, false), (mid(100), true)] {
        let mut stored = rig.stored();
        // The move's view went, but its checkpoint survives the view.
        Arc::make_mut(&mut stored.views).moved = Some(crate::neutral::views::Moved {
            through: cut.clone(),
            checkpoint: 500,
        });
        rig.compaction()
            .sessions
            .store_for_test()
            .put(&rig.key, &stored)
            .unwrap();
        rig.restart();
        let session = rig.runner.session(&rig.key).unwrap().unwrap();
        let before = rig.host.reads().0;
        let read = rig.runner.compaction_transcript(&rig.key, &session).await;
        assert_eq!(
            rig.host.reads().0,
            before,
            "a read listed the session from its start"
        );
        if gone {
            assert_eq!(read.unwrap_err().code, "compaction_unavailable");
            continue;
        }
        let (_, entries, window) = read.unwrap();
        let window = window.expect("the window after the move's cut");
        assert_eq!(
            (window.through.as_str(), window.checkpoint),
            (cut.as_str(), 500)
        );
        let first = entries
            .iter()
            .flat_map(|entry| entry.parts.iter().filter_map(|part| part.tag))
            .next();
        assert_eq!(first, Some(501));
    }
}

/// Append to the output text of the newest tool result at or before row `at`: OpenCode 2
/// keeps it in the calling step's row, Pi in a row of its own.
fn edit_tool_result(rows: &mut [Value], at: usize) {
    for row in rows[..=at].iter_mut().rev() {
        // `get_mut` rather than indexing, which would add the keys a row lacks.
        let output = if row["message"]["role"] == "toolResult" {
            row.pointer_mut("/message/content/0/text")
        } else {
            row.get_mut("content")
                .and_then(Value::as_array_mut)
                .and_then(|parts| parts.iter_mut().find(|part| part["type"] == "tool"))
                .and_then(|part| part.pointer_mut("/state/content/0/text"))
        };
        if let Some(Value::String(text)) = output {
            text.push_str(" (output edited)");
            return;
        }
    }
    panic!("no tool result at or before row {at}");
}

/// A view keeping about `about` of the newest rows, from `rows`: on Pi, a model step's
/// call and its result are rows of their own, and a cut never falls between them, so it
/// keeps more when the row it would cut through is a step's own row.
fn keeping(rows: &[Value], about: usize) -> usize {
    (about..rows.len())
        .find(|kept| rows[rows.len() - kept - 1]["message"]["role"] != "assistant")
        .unwrap()
}

/// A long session, every request built from kept work and afresh side by side: 30 turns
/// of three model steps over a window of a few hundred messages, with tool results
/// edited in place (the newest and one well back in the window), a send riding an
/// earlier result, a revert that reuses message ids, two new views and a model change.
/// Every step's plan bytes, estimate, stored state and part numbers must be the same.
async fn long_sessions_build_the_requests_built_afresh(shape: Shape) {
    let rows = shape.turns(0, 40, 3, 1_000);
    let first = keeping(&rows, 120);
    let mut pair = Pair::new(shape, rows).await;
    pair.step("setup").await;
    pair.hand_over(first).await;
    pair.step("the first view applies").await;
    for turn in 0..30 {
        pair.each(|rig| rig.prompt());
        for step in 0..3 {
            pair.step(&format!("turn {turn} step {step}")).await;
            // Rows the host hands out again unchanged are known by their pointer.
            if turn > 0 && step > 0 {
                assert_eq!(pair.compared, 0, "turn {turn} step {step}");
            }
            pair.each(|rig| rig.reply());
        }
        let label = |what: &str| format!("turn {turn}: {what}");
        match turn {
            4 => {
                pair.edit(|rows| {
                    let newest = rows.len() - 1;
                    edit_tool_result(rows, newest);
                });
                pair.step(&label("the newest tool result edited")).await;
            }
            7 => {
                let rows = pair.kept.host.rows.lock().unwrap().clone();
                let carrier = step_row(&rows, step_row(&rows, rows.len()));
                pair.each(|rig| rig.land_send("ride_long", carrier));
                pair.step(&label("a send rides an earlier result")).await;
            }
            10 => {
                pair.edit(|rows| {
                    // Back to the end of a step, so no call is left without its result.
                    let mut from = rows.len() - 5;
                    while rows[from - 1]["message"]["role"] == "assistant" {
                        from -= 1;
                    }
                    rows.truncate(from);
                    rows.extend(shape.prompt(from, 98_000_000));
                });
                pair.step(&label("a revert that reuses message ids")).await;
            }
            13 | 24 => {
                let kept = keeping(&pair.kept.host.rows.lock().unwrap(), 90);
                pair.hand_over(kept).await;
                pair.step(&label("a new view applies")).await;
            }
            17 => {
                pair.each(|rig| {
                    rig.rewrite(|session| {
                        session.host_model = Some(crate::management::OpenModel {
                            provider: "anthropic".into(),
                            id: "claude-sonnet-5".into(),
                        })
                    })
                });
                pair.step(&label("another model")).await;
            }
            20 => {
                pair.edit(|rows| {
                    let back = rows.len() - 40;
                    edit_tool_result(rows, back);
                });
                pair.step(&label("a tool result well back in the window edited"))
                    .await;
            }
            _ => {}
        }
    }
}

#[tokio::test]
async fn opencode2_long_sessions_build_the_requests_built_afresh() {
    long_sessions_build_the_requests_built_afresh(Shape::Opencode2).await;
}

#[tokio::test]
async fn pi_long_sessions_build_the_requests_built_afresh() {
    long_sessions_build_the_requests_built_afresh(Shape::Pi).await;
}
