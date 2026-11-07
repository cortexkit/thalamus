//! A step's fill reading through the runner (`crate::neutral::session::fill`): what a
//! session's compaction provider is told about how full the window is, and what the
//! session's runs are billed, when a step's usage sums its request's run on the requested
//! model and its rerun on a fallback model.

use std::sync::atomic::Ordering;

use cortexkit_role_llm_runner::run::RunUsage;
use cortexkit_role_llm_runner::usage::SessionUsage;
use serde_json::{json, Value};

use super::compaction::rig::{mid, pi_row, surface, Rig, Shape};
use super::store::entry_codec::opencode2::OpenCode2;
use super::store::entry_codec::EntryCodec;
use crate::neutral::session::fill::tests::{
    fallback_started, handoff_runs, handoff_tokens, step, summed_usage, summed_usage_signature,
    HANDOFF_BILLED,
};

/// The answering run's prompt size in [`runs`]: 2,000 + 985,000 + 3,000. Past the usable
/// window of the rig's model, so a request anchored on it rides as over the limit and
/// tells the provider its size.
const FILL: u64 = 990_000;
/// [`runs`] billed: 910,000 for the refused run and [`FILL`] for the fallback run.
const BILLED: u64 = 1_900_000;

/// A request's runs: the requested model's, refused, then the fallback model's.
fn runs() -> Value {
    json!([
        {"type": "message", "model": "claude-opus-5", "input_tokens": 10,
         "cache_read_input_tokens": 909_990, "output_tokens": 0},
        {"type": "fallback_message", "model": "claude-sonnet-5", "input_tokens": 2_000,
         "cache_read_input_tokens": 985_000, "cache_creation_input_tokens": 3_000,
         "output_tokens": 700},
    ])
}

/// Row `n`, a step the fallback model answered, written at `at` in `shape`'s stored
/// form, with its billed usage. On OpenCode 2, `started` marks it as the step where the
/// fallback started, and `measured` gives it the hidden item carrying its runs. Pi keeps
/// its thinking signature in the block itself, signed here as that item would be.
fn summed(shape: Shape, n: usize, at: u64, started: bool, measured: bool) -> Value {
    match shape {
        Shape::Opencode2 => {
            let mut hidden = Vec::new();
            if started {
                hidden.push(fallback_started(at));
            }
            if measured {
                hidden.push(summed_usage(runs(), at));
            }
            let tokens = json!({"input": 2_010, "output": 700, "reasoning": 0,
                "cache": {"read": 1_894_990, "write": 3_000}});
            step(&mid(n), at, tokens, hidden)
        }
        Shape::Pi => pi_row(
            n,
            at,
            json!({"role": "assistant", "stopReason": "stop", "timestamp": at,
                "content": [
                    {"type": "thinking", "thinking": "\u{2060}\u{2060}",
                     "thinkingSignature": summed_usage_signature(runs())},
                    {"type": "text", "text": "Done."}],
                "usage": {"input": 2_010, "output": 700, "cacheRead": 1_894_990,
                    "cacheWrite": 3_000}}),
        ),
    }
}

/// The params of the newest call to `method` the rig's provider received.
fn newest(rig: &Rig, method: &str) -> Value {
    rig.mc
        .calls_to(method)
        .pop()
        .unwrap_or_else(|| panic!("no {method} call"))["params"]
        .clone()
}

/// Send the provider the notice the session is owed, and answer the window's fullness it
/// carries.
async fn noticed(rig: &Rig) -> Value {
    rig.runner.compaction_notify(&rig.key).await.unwrap();
    newest(rig, "compaction.notice")["conditions"]["last_prompt_tokens"].clone()
}

/// A session on `shape` whose newest step the fallback model answered, then a later one
/// marked only as where a fallback started, which keeps no run of its own on OpenCode 2:
/// what the provider is told at each, by its notices and by the ride a changed system
/// text makes the next request take. `expected` is the first step's fill reading, and
/// `passed_over` says whether the later step has none, so that requests are still sized
/// from the first.
async fn told_after_a_summed_step(shape: Shape, expected: u64, passed_over: bool) {
    let mut rig = Rig::new(shape, shape.turns(0, 1, 1, 1_000)).await;
    rig.mc.unrecorded.store(false, Ordering::Relaxed);
    let (system, tools) = surface();
    let first = rig.step(&system, &tools).await;
    // The request just sent was answered by the fallback model.
    rig.push(summed(shape, rig.next(), rig.at_ms + 1, true, true));
    rig.prompt();
    assert_eq!(noticed(&rig).await, expected, "the notice after the step");
    let second = rig.step(&format!("{system} Updated."), &tools).await;
    let ride = newest(&rig, "compaction.ride");
    assert_eq!(ride["conditions"]["last_prompt_tokens"], expected, "{ride}");
    assert_eq!(
        ride["request_tokens"],
        expected + (second.estimate - first.estimate),
        "the request is sized from the step's fill reading: {ride}"
    );

    rig.push(summed(shape, rig.next(), rig.at_ms + 1, true, false));
    rig.prompt();
    assert_eq!(
        noticed(&rig).await,
        expected,
        "the notice after the next step"
    );
    let third = rig.step(&format!("{system} Updated again."), &tools).await;
    let ride = newest(&rig, "compaction.ride");
    assert_eq!(ride["conditions"]["last_prompt_tokens"], expected, "{ride}");
    // The request the step with the newest fill reading answered.
    let anchor = if passed_over { &first } else { &second };
    assert_eq!(
        ride["request_tokens"],
        expected + (third.estimate - anchor.estimate),
        "{ride}"
    );
}

/// On OpenCode 2, the provider is told the answering run's prompt size, never the billed
/// sum, which would put the window past full; a later summed step with no runs of its own
/// is passed over.
#[tokio::test]
async fn opencode2_tells_the_provider_the_answering_runs_prompt() {
    told_after_a_summed_step(Shape::Opencode2, FILL, true).await;
}

/// Pi keeps no step whose usage sums more than one run, so each of its steps tells the
/// provider its usage, whatever its thinking is signed with.
#[tokio::test]
async fn pi_tells_the_provider_its_steps_usage() {
    told_after_a_summed_step(Shape::Pi, BILLED, false).await;
}

/// A step the fallback model answered is billed both runs: its usage, and the run and
/// session totals it adds to, are the sum, not its fill reading.
#[test]
fn a_summed_step_bills_both_runs() {
    let row = step(
        "msg_a",
        40,
        handoff_tokens(),
        vec![fallback_started(40), summed_usage(handoff_runs(), 40)],
    );
    let facts = OpenCode2.decode(&row).run_facts;
    assert!(facts.step);
    assert_eq!(facts.usage.input_tokens, Some(2_012));
    assert_eq!(facts.usage.cached_input_tokens, Some(959_988));
    assert_eq!(facts.usage.cache_write_tokens, Some(5_281));
    let mut run = RunUsage::default();
    run.record_step(
        &facts.provider,
        &facts.model,
        facts.variant.as_deref(),
        facts.usage,
    );
    let mut session = SessionUsage::new("run-1");
    session.record_step(
        &facts.provider,
        &facts.model,
        facts.variant.as_deref(),
        facts.usage,
    );
    for (label, usage) in [
        ("run", serde_json::to_value(&run).unwrap()),
        ("session", serde_json::to_value(&session).unwrap()),
    ] {
        let prompt: u64 = ["input_tokens", "cached_input_tokens", "cache_write_tokens"]
            .iter()
            .map(|key| usage[key].as_u64().unwrap_or(0))
            .sum();
        assert_eq!(prompt, HANDOFF_BILLED, "{label}: {usage}");
    }
}
