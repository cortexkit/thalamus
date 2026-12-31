//! Rows are written in the shape OpenCode 2.2.3 stores them (`session_message`, with an
//! assistant row's `session_part` items joined in as `content`): a reasoning item is
//! `{type, text, native, time}`, its provider's signature in `native.signature`, as in
//! `neutral::opencode2`'s tests. The marked steps carry the hidden reasoning items a
//! provider plugin adds to a step whose usage sums a request's run on the requested model
//! and its rerun on a fallback model.

use cortexkit_role_compaction::read::Entry;
use cortexkit_role_compaction::setup::ModelRef;
use serde_json::{json, Value};

use super::{answering_prompt, Fill, StepFills};
use crate::neutral::session::{measured_estimate, Facts, Unasked};
use crate::neutral::views::Rendered;
use crate::neutral::{number, opencode2, pi, Known};

/// The prompt size of the fallback run in [`handoff_runs`]: 2,000 + 500,000 + 5,281.
pub(crate) const HANDOFF_FILL: u64 = 507_281;
/// The billed prompt size of [`handoff_runs`], both runs summed: 967,281.
pub(crate) const HANDOFF_BILLED: u64 = 967_281;

/// The runs of the request a fallback model first answered: the requested model's,
/// refused, then the fallback model's.
pub(crate) fn handoff_runs() -> Value {
    json!([
        {"type": "message", "model": "claude-opus-5-5", "input_tokens": 12,
         "cache_read_input_tokens": 459_988, "output_tokens": 0},
        {"type": "fallback_message", "model": "claude-sonnet-5", "input_tokens": 2_000,
         "cache_read_input_tokens": 500_000, "cache_creation_input_tokens": 5_281,
         "output_tokens": 800},
    ])
}

/// The billed counts of [`handoff_runs`] as OpenCode stores them: `input` is the
/// uncached input, both runs summed.
pub(crate) fn handoff_tokens() -> Value {
    json!({"input": 2_012, "output": 800, "reasoning": 0,
           "cache": {"read": 959_988, "write": 5_281}})
}

/// The signature of the hidden item that carries `runs`, a step's runs, in order.
pub(crate) fn summed_usage_signature(runs: Value) -> String {
    format!(
        "cortexkit-server-fallback-usage-v1:{}",
        json!({"iterations": runs})
    )
}

/// The signature of the hidden item marking the step where the fallback started.
pub(crate) fn fallback_started_signature() -> String {
    format!(
        "cortexkit-server-fallback-v1:{}",
        json!({"from": "claude-opus-5-5", "to": "claude-sonnet-5"})
    )
}

/// A hidden reasoning item: `text` word joiners, signed `signature`.
pub(crate) fn hidden(text: &str, signature: String, at: u64) -> Value {
    json!({"type": "reasoning", "text": text, "native": {"signature": signature},
           "time": {"created": at, "completed": at}})
}

/// The item that carries a summed step's runs.
pub(crate) fn summed_usage(runs: Value, at: u64) -> Value {
    hidden("\u{2060}\u{2060}", summed_usage_signature(runs), at)
}

/// The item marking the step where the fallback started.
pub(crate) fn fallback_started(at: u64) -> Value {
    hidden("\u{2060}", fallback_started_signature(), at)
}

/// An assistant step written at `at`, with OpenCode's stored `tokens` and the `hidden`
/// items before its own signed thinking and its answer.
pub(crate) fn step(id: &str, at: u64, tokens: Value, hidden: Vec<Value>) -> Value {
    let mut content = hidden;
    content.extend([
        json!({"type": "reasoning", "text": "Checking the plan.",
               "native": {"signature": "EqQBCkYIBxgCKkDsig"},
               "time": {"created": at, "completed": at}}),
        json!({"type": "text", "text": "Done."}),
    ]);
    json!({"id": id, "type": "assistant", "agent": "build",
           "model": {"providerID": "anthropic", "id": "claude-opus-5-5", "variant": "default"},
           "time": {"created": at, "completed": at + 1}, "finish": "stop",
           "content": content, "tokens": tokens})
}

fn user(id: &str, at: u64) -> Value {
    json!({"id": id, "type": "user", "time": {"created": at}, "text": "Go on."})
}

fn tokens(input: u64, read: u64, write: u64) -> Value {
    json!({"input": input, "output": 500, "reasoning": 0, "cache": {"read": read, "write": write}})
}

/// A session's steps, each after a prompt: one model answered `a1`; the fallback model
/// answered `a2` (where it started) and `a3` (sent to it still); `a4` and `a5` were
/// summed too but keep no run of their own (the start marker only, or runs that don't
/// parse).
fn session() -> Vec<Value> {
    let sticky = json!([
        {"type": "message", "model": "claude-opus-5-5", "input_tokens": 10,
         "cache_read_input_tokens": 470_000, "output_tokens": 0},
        {"type": "fallback_message", "model": "claude-sonnet-5", "input_tokens": 1_500,
         "cache_read_input_tokens": 510_000, "output_tokens": 600},
    ]);
    vec![
        user("u1", 10),
        step("a1", 20, tokens(300, 120_000, 700), vec![]),
        user("u2", 30),
        step(
            "a2",
            40,
            handoff_tokens(),
            vec![fallback_started(40), summed_usage(handoff_runs(), 40)],
        ),
        user("u3", 50),
        step(
            "a3",
            60,
            tokens(1_510, 980_000, 0),
            vec![summed_usage(sticky, 60)],
        ),
        user("u4", 70),
        step(
            "a4",
            80,
            tokens(2_000, 950_000, 0),
            vec![fallback_started(80)],
        ),
        user("u5", 90),
        step(
            "a5",
            100,
            tokens(2_000, 958_000, 0),
            vec![hidden(
                "\u{2060}\u{2060}",
                "cortexkit-server-fallback-usage-v1:{\"iterations\":[".into(),
                100,
            )],
        ),
    ]
}

fn facts(fills: StepFills) -> Facts {
    Facts {
        harness: crate::runner::host::OPENCODE2.into(),
        child_sessions_available: true,
        provider: "magic-context".into(),
        preset: "head".into(),
        model: ModelRef::new("anthropic", "claude-opus-5-5"),
        preserved_reasoning: None,
        media: None,
        context_window: 1_000_000,
        output_reserve: 32_000,
        surface: None,
        notes_tokens: None,
        fills,
        detects_cache_expiry: false,
        detects_account_change: false,
        child_harness: None,
        host_can_compact: false,
        requests_follow_setup: false,
        signed_floor: None,
        reported_floor: None,
        unknown_through: None,
        signs_after: None,
    }
}

fn mapped(rows: &[Value]) -> Vec<Entry> {
    let mut entries = opencode2::entries(rows, 1, &Known::default()).unwrap();
    number(0, &mut entries);
    entries
}

/// The `last_prompt_tokens` a notice or ride over `rows` carries, the steps' fills read
/// as the runner reads them.
fn last_prompt_tokens(rows: &[Value]) -> Value {
    let conditions =
        facts(opencode2::fills(rows)).conditions(&mapped(rows), None, &Default::default(), false);
    serde_json::to_value(conditions).unwrap()["last_prompt_tokens"].clone()
}

fn request(at_ms: u64, estimate: u64) -> Rendered {
    Rendered {
        at_ms,
        view: None,
        shown: None,
        estimate: Some(estimate),
    }
}

/// The run that answered is the last one a fallback model ran, its uncached input plus
/// its cache reads and writes; a cache count left out is 0. With no such run, or a count
/// that isn't a whole number, there is no reading.
#[test]
fn the_answering_run_is_the_last_fallback_run() {
    assert_eq!(answering_prompt(&handoff_runs()), Some(HANDOFF_FILL));
    let twice = json!([
        {"type": "message", "input_tokens": 9_000},
        {"type": "fallback_message", "input_tokens": 7_000, "cache_read_input_tokens": 1},
        {"type": "fallback_message", "input_tokens": 300, "cache_read_input_tokens": 40_000},
    ]);
    assert_eq!(
        answering_prompt(&twice),
        Some(40_300),
        "the last fallback run"
    );
    let uncached = json!([{"type": "fallback_message", "input_tokens": 1_234}]);
    assert_eq!(
        answering_prompt(&uncached),
        Some(1_234),
        "missing caches are 0"
    );
    let unanswered = json!([{"type": "message", "input_tokens": 9_000}]);
    assert_eq!(answering_prompt(&unanswered), None, "no fallback run");
    let text = json!([{"type": "fallback_message", "input_tokens": "1234"}]);
    assert_eq!(answering_prompt(&text), None, "a count that isn't a number");
    let zero = json!([{"type": "fallback_message", "input_tokens": 0}]);
    assert_eq!(answering_prompt(&zero), None, "nothing measured");
    assert_eq!(
        answering_prompt(&json!({"iterations": []})),
        None,
        "not a list"
    );
}

/// Each kind of stored step reads its fill: the step where the fallback started and a
/// later one sent to it still read their fallback run; a summed step that keeps no run
/// of its own (the start marker only, runs that don't parse, runs with no fallback run)
/// has no reading; a step one model answered reads its usage, whatever its own thinking
/// is signed with.
#[test]
fn opencode2_steps_read_the_answering_runs_prompt_when_their_usage_is_summed() {
    let rows = session();
    let fill = |id: &str| opencode2::fill(rows.iter().find(|row| row["id"] == id).unwrap());
    assert_eq!(fill("a1"), Fill::Usage, "one model answered");
    assert_eq!(
        fill("a2"),
        Fill::Answered(HANDOFF_FILL),
        "the fallback started"
    );
    assert_eq!(
        fill("a3"),
        Fill::Answered(511_500),
        "still on the fallback model"
    );
    assert_eq!(fill("a4"), Fill::Unmeasured, "the start marker only");
    assert_eq!(fill("a5"), Fill::Unmeasured, "runs that don't parse");
    let no_fallback = step(
        "a6",
        110,
        tokens(10, 20, 0),
        vec![summed_usage(
            json!([{"type": "message", "input_tokens": 30}]),
            110,
        )],
    );
    assert_eq!(
        opencode2::fill(&no_fallback),
        Fill::Unmeasured,
        "no fallback run"
    );
    let after_start = step(
        "a7",
        120,
        handoff_tokens(),
        vec![summed_usage(handoff_runs(), 120), fallback_started(120)],
    );
    assert_eq!(
        opencode2::fill(&after_start),
        Fill::Answered(HANDOFF_FILL),
        "the runs count wherever the start marker is"
    );
}

/// A step's usage on its entry is what was billed: both runs summed, the hidden items
/// changing nothing of it.
#[test]
fn entries_keep_the_billed_sum_as_their_usage() {
    let entries = mapped(&session());
    let usage = |id: &str| {
        entries
            .iter()
            .find(|entry| entry.mid == id)
            .unwrap()
            .usage
            .unwrap()
    };
    let handoff = usage("a2");
    assert_eq!(handoff.prompt_tokens, Some(HANDOFF_BILLED));
    assert_eq!(handoff.cache_read_tokens, Some(959_988));
    assert_eq!(handoff.cache_write_tokens, Some(5_281));
    assert_eq!(usage("a3").prompt_tokens, Some(981_510));
    assert_eq!(usage("a4").prompt_tokens, Some(952_000));
    assert_eq!(usage("a5").prompt_tokens, Some(960_000));
    assert_eq!(usage("a1").prompt_tokens, Some(121_000));
}

/// How full the window is, as notices and rides tell the provider, is the newest step's
/// fill reading: a summed step's answering run, never its billed sum. A summed step with
/// no reading is passed over for the step before it, and the next step one model answers
/// reads its usage again.
#[test]
fn notices_and_rides_carry_the_newest_steps_fill_reading() {
    let rows = session();
    let through = |id: &str| {
        let at = rows.iter().position(|row| row["id"] == id).unwrap();
        last_prompt_tokens(&rows[..=at])
    };
    assert_eq!(through("a1"), 121_000, "one model answered");
    assert_eq!(through("a2"), HANDOFF_FILL, "the fallback started");
    assert_eq!(through("a3"), 511_500, "still on the fallback model");
    assert_eq!(through("a4"), 511_500, "the start marker only: passed over");
    assert_eq!(through("a5"), 511_500, "runs that don't parse: passed over");
    let mut rows = rows;
    rows.extend([
        user("u6", 110),
        step("a6", 120, tokens(400, 125_000, 600), vec![]),
    ]);
    assert_eq!(
        last_prompt_tokens(&rows),
        126_000,
        "one model answered again"
    );
}

/// A request's size is anchored on the newest step's fill reading: the steps after it
/// with no reading are passed over, and the anchor is that step's answering run plus how
/// much the runner's estimate grew since the request that step answered.
#[test]
fn a_request_is_sized_from_the_newest_steps_fill_reading() {
    let rows = session();
    let entries = mapped(&rows);
    let fills = opencode2::fills(&rows);
    // The requests `a3`, `a4` and `a5` answered, each kept with the runner's estimate.
    let kept = [
        request(55, 400_000),
        request(75, 405_000),
        request(95, 410_000),
    ];
    assert_eq!(
        measured_estimate(&entries, &fills, &kept, 412_000, &Unasked::none()),
        511_500 + 12_000,
        "a3's fallback run, grown by what the estimate grew since a3's request"
    );
    // Through `a2`, the step where the fallback started, answering the request at 35.
    let handoff = &rows[..4];
    assert_eq!(handoff[3]["id"], "a2");
    assert_eq!(
        measured_estimate(
            &mapped(handoff),
            &opencode2::fills(handoff),
            &[request(35, 400_000)],
            401_000,
            &Unasked::none(),
        ),
        HANDOFF_FILL + 1_000,
        "a2's fallback run"
    );
}

/// Pi keeps no step whose usage sums more than one run: every Pi step reads its usage,
/// even one whose thinking is signed as a summed step's hidden item is.
#[test]
fn pi_steps_read_their_usage() {
    let rows = [
        json!({"type": "message", "id": "p1", "parentId": null,
               "timestamp": "2026-11-05T00:00:01.000Z",
               "message": {"role": "user", "content": [{"type": "text", "text": "Go on."}],
                           "timestamp": 1_000}}),
        json!({"type": "message", "id": "p2", "parentId": "p1",
               "timestamp": "2026-11-05T00:00:02.000Z",
               "message": {"role": "assistant", "stopReason": "stop", "timestamp": 2_000,
                           "content": [
                               {"type": "thinking", "thinking": "\u{2060}\u{2060}",
                                "thinkingSignature": summed_usage_signature(handoff_runs())},
                               {"type": "text", "text": "Done."}],
                           "usage": {"input": 2_012, "output": 800, "cacheRead": 959_988,
                                     "cacheWrite": 5_281}}}),
    ];
    let mut entries = pi::entries(&rows, 1, &Known::default()).unwrap();
    number(0, &mut entries);
    let step = entries.iter().find(|entry| entry.mid == "p2").unwrap();
    assert_eq!(
        step.usage.as_ref().unwrap().prompt_tokens,
        Some(HANDOFF_BILLED)
    );
    assert_eq!(StepFills::default().reading(step), Some(HANDOFF_BILLED));
    let conditions =
        facts(StepFills::default()).conditions(&entries, None, &Default::default(), false);
    assert_eq!(
        serde_json::to_value(conditions).unwrap()["last_prompt_tokens"],
        HANDOFF_BILLED
    );
}
