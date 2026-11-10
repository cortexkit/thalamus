//! A step's fill reading through the runner (`crate::neutral::session::fill`): what a
//! session's compaction provider is told about how full the window is, and what the
//! session's runs are billed, when a step's usage sums its request's run on the requested
//! model and its rerun on a fallback model; and which view the request behind a reading
//! was rendered with (`crate::neutral::session::prompt_view`).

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
        Shape::ClaudeCode => unreachable!("the fallback's summed usage is OpenCode 2's and Pi's"),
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

/// Have the rig's provider answer each ride from now on with view `version`, which has no
/// edits and so leaves the request as it was. A step whose over-limit ride brings no view
/// is withheld from the model, and a step must go out for its request to be sized.
fn rides_bring_a_view(rig: &Rig, version: u64) {
    let view = cortexkit_role_compaction::view::View::seal(version, Vec::new());
    *rig.mc.ride_view.lock().unwrap() = Some(serde_json::to_value(view).unwrap());
}

/// A session on `shape` whose newest step the fallback model answered, then a later one
/// marked only as where a fallback started, which keeps no run of its own on OpenCode 2:
/// what the provider is told at each, by its notices and by the ride a changed system
/// text makes the next request take. `expected` is the first step's fill reading, and
/// `passed_over` says whether the later step has none, so that requests are still sized
/// from the first. Each ride brings the provider a view that changes nothing, so the steps
/// over the window still go out ([`rides_bring_a_view`]).
async fn told_after_a_summed_step(shape: Shape, expected: u64, passed_over: bool) {
    let mut rig = Rig::new(shape, shape.turns(0, 1, 1, 1_000)).await;
    rig.mc.unrecorded.store(false, Ordering::Relaxed);
    let (system, tools) = surface();
    let first = rig.step(&system, &tools).await;
    // The request just sent was answered by the fallback model.
    rig.push(summed(shape, rig.next(), rig.at_ms + 1, true, true));
    rig.prompt();
    assert_eq!(noticed(&rig).await, expected, "the notice after the step");
    rides_bring_a_view(&rig, 1);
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
    rides_bring_a_view(&rig, 2);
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
/// is passed over. The provider answers each over-limit ride with a view that changes
/// nothing: a ride answered with nothing would withhold the step from the model.
#[tokio::test]
async fn opencode2_tells_the_provider_the_answering_runs_prompt() {
    told_after_a_summed_step(Shape::Opencode2, FILL, true).await;
}

/// Pi keeps no step whose usage sums more than one run, so each of its steps tells the
/// provider its usage, whatever its thinking is signed with. The provider answers each
/// over-limit ride with a view that changes nothing: a ride answered with nothing would
/// withhold the step from the model.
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

/// On `shape`, through the runner's own step and notice paths: the reading a notice
/// carries names the view its request was rendered with, 0 for none. Once a newer view
/// has applied at a later request whose reply isn't in yet, the ride before that request
/// and the notice after it still name the view the reading's own request rendered with:
/// a provider taking that reading as measured under its newest view would build another
/// view for nothing. Taking the view applied now would name the newer one.
async fn readings_name_the_view_of_their_request(shape: Shape) {
    let mut rig = Rig::new(shape, shape.turns(0, 3, 2, 1_000)).await;
    rig.mc.unrecorded.store(false, Ordering::Relaxed);
    let (system, tools) = surface();

    assert_eq!(rig.step(&system, &tools).await.view_version, None);
    rig.reply();
    rig.runner.compaction_notify(&rig.key).await.unwrap();
    let after = newest(&rig, "compaction.notice");
    assert!(
        after["conditions"]["last_prompt_tokens"].as_u64() > Some(0),
        "{after}"
    );
    assert_eq!(after["conditions"]["last_prompt_view"], 0, "{after}");

    rig.version = 4;
    rig.hand_over(4).await;
    assert_eq!(rig.step(&system, &tools).await.view_version, Some(5));
    rig.reply();
    rig.hand_over(4).await;
    // A changed system text makes the request ride.
    let step = rig.step(&format!("{system} Updated."), &tools).await;
    assert_eq!(step.view_version, Some(6));
    let ride = newest(&rig, "compaction.ride");
    assert_eq!(ride["applied_view"]["version"], 6, "{ride}");
    assert_eq!(ride["conditions"]["last_prompt_view"], 5, "{ride}");
    rig.runner.compaction_notify(&rig.key).await.unwrap();
    let stale = newest(&rig, "compaction.notice");
    assert_eq!(stale["applied_view"]["version"], 6, "{stale}");
    assert_eq!(stale["conditions"]["last_prompt_view"], 5, "{stale}");

    rig.reply();
    rig.runner.compaction_notify(&rig.key).await.unwrap();
    let current = newest(&rig, "compaction.notice");
    assert_eq!(current["conditions"]["last_prompt_view"], 6, "{current}");
}

#[tokio::test]
async fn opencode2_readings_name_the_view_of_their_request() {
    readings_name_the_view_of_their_request(Shape::Opencode2).await;
}

#[tokio::test]
async fn pi_readings_name_the_view_of_their_request() {
    readings_name_the_view_of_their_request(Shape::Pi).await;
}

fn pending_note(rig: &Rig, text: &str) {
    let session = rig.runner.session(&rig.key).unwrap().unwrap();
    let run: super::RunRecord = serde_json::from_value(json!({
        "run_id": "sizing-run", "lineage": session.lineage, "send_id": "first",
        "state": "active", "start_message": mid(0),
    }))
    .unwrap();
    rig.runner
        .store
        .write(&rig.key, |tx| tx.put_run(&run.run_id, &run))
        .unwrap();
    rig.rewrite(|session| {
        session.change.pending = Some(
            serde_json::from_value(json!({
                "generation": 2, "policy": "notes_until_rebuild", "plan_identity": "p2",
                "accepted_lineage": session.lineage, "selections": [], "tools": [],
                "tools_changed": false,
                "baseline": {"items": [], "tool_names": [], "accepted_generation": 2,
                    "applied_generation": 0, "rungs": {"tools": [], "system_text": []}},
                "system_note": text, "system_changed": true,
            }))
            .unwrap(),
        );
    });
}

fn measured_reply(rig: &Rig, prompt_tokens: u64) {
    let mut rows = rig.shape.step(rig.next(), rig.at_ms + 1);
    match rig.shape {
        Shape::Opencode2 => {
            rows[0]["tokens"] = json!({"input": prompt_tokens, "output": 300,
            "reasoning": 0, "cache": {"read": 0, "write": 0}})
        }
        Shape::Pi => {
            rows[0]["message"]["usage"] = json!({"input": prompt_tokens, "output": 300,
            "cacheRead": 0, "cacheWrite": 0})
        }
        Shape::ClaudeCode => {
            rows[0]["usage"] = json!({"input_tokens": prompt_tokens,
            "output_tokens": 300, "cache_read_input_tokens": 0, "cache_creation_input_tokens": 0})
        }
    }
    for row in rows {
        rig.push(row);
    }
}

#[tokio::test]
async fn a_new_plan_note_is_measured_once_from_its_first_request() {
    use super::plan_notes::{forms, First, RunStart};
    let shape = Shape::Opencode2;
    let rows = shape.turns(0, 1, 1, 1_000);
    let mut plain = Rig::new(shape, rows.clone()).await;
    let mut noted = Rig::new(shape, rows).await;
    let (system, tools) = surface();
    plain.step(&system, &tools).await;
    noted.step(&system, &tools).await;
    for rig in [&plain, &noted] {
        rig.mc.unrecorded.store(false, Ordering::Relaxed);
        measured_reply(rig, FILL);
        rig.prompt();
        rides_bring_a_view(rig, 1);
    }
    // 128 UTF-8 bytes: the estimate must add 32 tokens, not 64 characters / 4.
    let text = "é".repeat(64);
    pending_note(&noted, &text);
    let route = Some("anthropic/claude-opus-5");
    noted
        .runner
        .run_start_reconcile(&noted.key, route, Some(forms::SYSTEM), RunStart::Runner)
        .await
        .unwrap();
    let preview = noted
        .runner
        .take_plan_note_preview(&noted.key)
        .expect("the first request's preview");
    assert_eq!(preview.texts, [text]);
    noted
        .runner
        .run_start_reconcile(&noted.key, route, Some(forms::SYSTEM), RunStart::Runner)
        .await
        .unwrap();
    for rig in [&plain, &noted] {
        rig.runner.compaction_notify(&rig.key).await.unwrap();
    }
    assert_eq!(
        newest(&noted, "compaction.notice")["conditions"]["system_tokens"]["count"]
            .as_u64()
            .unwrap(),
        newest(&plain, "compaction.notice")["conditions"]["system_tokens"]["count"]
            .as_u64()
            .unwrap()
            + 32,
        "legacy providers receive the pending note in the system count"
    );
    let without = plain.step(&system, &tools).await;
    let with = noted.step(&system, &tools).await;
    assert_eq!(
        with.estimate,
        without.estimate + 32,
        "the first note-carrying estimate"
    );
    assert_eq!(
        newest(&noted, "compaction.ride")["request_tokens"]
            .as_u64()
            .unwrap(),
        newest(&plain, "compaction.ride")["request_tokens"]
            .as_u64()
            .unwrap()
            + 32,
        "the provider's measure is anchored before the note appeared"
    );
    assert!(
        noted.runner.take_plan_note_preview(&noted.key).is_none(),
        "the preview was consumed"
    );
    noted
        .runner
        .deliver_plan_note(&noted.key, route, Some(forms::SYSTEM))
        .await
        .unwrap();
    let delivered = noted.runner.listed_plan_notes(&noted.key).unwrap();
    assert_eq!(
        delivered[0].texts, preview.texts,
        "preview and delivery use the same candidate"
    );
    noted
        .runner
        .record_request_first(&noted.key, First::of_plan(&with.plan))
        .await
        .unwrap();
    noted.rewrite(|session| {
        let pending = session.change.pending.as_mut().unwrap();
        pending.generation = 3;
        pending.system_note = Some("A later refresh waits for the next run.".into());
    });
    noted
        .runner
        .run_start_reconcile(&noted.key, route, Some(forms::SYSTEM), RunStart::Runner)
        .await
        .unwrap();
    assert!(noted.runner.take_plan_note_preview(&noted.key).is_none());
    noted
        .runner
        .deliver_plan_note(&noted.key, route, Some(forms::SYSTEM))
        .await
        .unwrap();
    assert_eq!(
        noted.runner.listed_plan_notes(&noted.key).unwrap(),
        delivered,
        "a refresh after the first request waits for the next run"
    );
    for (rig, measured) in [(&plain, FILL), (&noted, FILL + 32)] {
        measured_reply(rig, measured);
        rides_bring_a_view(rig, 2);
    }
    let without = plain.step(&system, &tools).await;
    let with = noted.step(&system, &tools).await;
    assert_eq!(
        with.estimate,
        without.estimate + 32,
        "the second step uses the listed note"
    );
    assert_eq!(
        newest(&noted, "compaction.ride")["request_tokens"]
            .as_u64()
            .unwrap(),
        newest(&plain, "compaction.ride")["request_tokens"]
            .as_u64()
            .unwrap()
            + 32,
        "the measured note is not added twice"
    );

    noted.rewrite(|session| {
        session.change.notes.clear();
        session.change.pending = None;
    });
    for rig in [&plain, &noted] {
        rides_bring_a_view(rig, 3);
    }
    let without = plain.step(&system, &tools).await;
    let with = noted.step(&system, &tools).await;
    assert_eq!(
        with.estimate, without.estimate,
        "a rebuild removes the note"
    );
    assert_eq!(
        newest(&noted, "compaction.ride")["request_tokens"],
        newest(&plain, "compaction.ride")["request_tokens"],
        "the note leaves the measured anchor on the first request without it"
    );
}

#[tokio::test]
async fn a_pending_notes_count_is_unknown_until_its_request_form_is_known() {
    use super::plan_notes::{forms, RunStart};
    let mut rig = Rig::new(Shape::Opencode2, Shape::Opencode2.turns(0, 1, 1, 1_000)).await;
    let (system, tools) = surface();
    rig.step(&system, &tools).await;
    rig.mc.unrecorded.store(false, Ordering::Relaxed);
    rig.runner.compaction_notify(&rig.key).await.unwrap();
    let initial = newest(&rig, "compaction.notice")["conditions"].clone();
    let system_count = initial["system_tokens"]["count"].as_u64().unwrap();
    pending_note(&rig, &"é".repeat(64));
    rig.runner.compaction_notify(&rig.key).await.unwrap();
    let unknown = newest(&rig, "compaction.notice")["conditions"].clone();
    assert!(unknown.get("notes_tokens").is_none());
    assert!(
        unknown.get("system_tokens").is_none(),
        "the legacy combined count is unknown"
    );
    assert_eq!(unknown["tools_tokens"], initial["tools_tokens"]);
    rig.runner
        .run_start_reconcile(
            &rig.key,
            Some("anthropic/claude-opus-5"),
            Some(forms::SYSTEM),
            RunStart::Runner,
        )
        .await
        .unwrap();
    rig.runner.compaction_notify(&rig.key).await.unwrap();
    assert_eq!(
        newest(&rig, "compaction.notice")["conditions"]["system_tokens"]["count"],
        system_count + 32
    );
    rig.rewrite(|session| {
        let pending = session.change.pending.as_mut().unwrap();
        pending.system_changed = false;
        pending.system_note = None;
    });
    rig.runner.compaction_notify(&rig.key).await.unwrap();
    assert_eq!(
        newest(&rig, "compaction.notice")["conditions"]["system_tokens"]["count"],
        system_count,
        "a change that produces no note has a known zero count"
    );
}

fn land_turn_note(rig: &Rig, mode: &str, text: &str) {
    rig.land_send("turn-note", 1);
    let mut send: Value = rig
        .runner
        .store
        .read(&rig.key, |tx| tx.send("turn-note"))
        .unwrap()
        .unwrap();
    send["delivery"] = json!(mode);
    send["ordered"]["landed_as"] = json!(mode);
    send["ordered"]["tool_result"]["forms"] = json!([mode]);
    send["ordered"]["tool_result"]["rendered"] =
        json!(format!("{}{text}", super::tool_result::SEPARATOR));
    rig.runner
        .store
        .write(&rig.key, |tx| tx.put_send("turn-note", &send))
        .unwrap();
}

#[tokio::test]
async fn a_flush_before_the_first_step_invalidates_its_plan_note_preview() {
    use super::plan_notes::{forms, RunStart};
    let shape = Shape::Opencode2;
    let rows = shape.turns(0, 1, 1, 1_000);
    let mut plain = Rig::new(shape, rows.clone()).await;
    let mut noted = Rig::new(shape, rows).await;
    pending_note(&noted, &"é".repeat(64));
    let route = Some("anthropic/claude-opus-5");
    noted
        .runner
        .run_start_reconcile(&noted.key, route, Some(forms::SYSTEM), RunStart::Runner)
        .await
        .unwrap();
    noted.rewrite(|session| session.change.flush_requested = true);
    let (system, tools) = surface();
    let without = plain.step(&system, &tools).await;
    let with = noted.step(&system, &tools).await;
    assert_eq!(
        with.estimate, without.estimate,
        "the preview is revalidated at the step"
    );
    noted
        .runner
        .deliver_plan_note(&noted.key, route, Some(forms::SYSTEM))
        .await
        .unwrap();
    assert!(noted
        .runner
        .listed_plan_notes(&noted.key)
        .unwrap()
        .is_empty());
}

async fn clear_turn_note(rig: &Rig) {
    let anchor = if rig.shape == Shape::ClaudeCode {
        "toolu_1"
    } else {
        "call_1"
    };
    assert!(rig.runner.take_turn_note_report(&rig.key, &json!({
        "kind": "turn_note_skipped", "after_tool_use_id": anchor, "reason": "next_user_message",
    })).await);
}

async fn entries_page(rig: &Rig) -> Value {
    rig.runner
        .compaction_serve(
            &rig.provider,
            "session.entries",
            json!({"select": {"by": "after"}, "detail": "full"}),
        )
        .await
        .unwrap()["entries"]
        .clone()
}

#[tokio::test]
async fn turn_notes_are_sized_once_and_clear_at_the_next_user_message() {
    for shape in [Shape::Opencode2, Shape::Pi, Shape::ClaudeCode] {
        for mode in ["turn_system", "turn_system_cleared"] {
            let rows = shape.turns(0, 1, 1, 1_000);
            let mut live = Rig::new(shape, rows.clone()).await;
            let mut cleared = Rig::new(shape, rows).await;
            // 192 UTF-8 bytes but 256 JSON-escaped payload bytes: 48 live tokens.
            let text = "é\n".repeat(64);
            for rig in [&live, &cleared] {
                land_turn_note(rig, mode, &text);
            }
            clear_turn_note(&cleared).await;
            let page = entries_page(&live).await;
            let entries: Vec<cortexkit_role_compaction::read::Entry> =
                serde_json::from_value(page.clone()).unwrap();
            let delivered = entries
                .iter()
                .flat_map(|entry| &entry.parts)
                .find_map(|part| match &part.body {
                    cortexkit_role_compaction::part::PartBody::Tool(tool) => Some(&tool.delivered),
                    _ => None,
                })
                .expect("the tool's delivered list");
            assert_eq!(
                serde_json::to_value(delivered).unwrap(),
                json!([{"sender": "magic-context", "text": text, "text_bytes": 192,
                "tokens": {"count": 127}, "send_id": "turn-note", "forms": [mode]}]),
                "the entries page keeps the original note"
            );
            let (system, tools) = surface();
            let with = live.step(&system, &tools).await;
            let without = cleared.step(&system, &tools).await;
            assert_eq!(
                with.estimate,
                without.estimate + 48,
                "a live note is counted once in UTF-8 bytes: {shape:?}/{mode}"
            );
            assert_eq!(
                entries_page(&live).await,
                page,
                "sizing never edits the entries page"
            );
            for rig in [&live, &cleared] {
                rig.mc.unrecorded.store(false, Ordering::Relaxed);
                rig.runner.compaction_notify(&rig.key).await.unwrap();
            }
            assert_eq!(
                newest(&live, "compaction.notice")["conditions"]["system_tokens"],
                newest(&cleared, "compaction.notice")["conditions"]["system_tokens"],
                "cleared turn reminders are outside persistent notice counts"
            );
            for (rig, measured) in [(&live, FILL + 48), (&cleared, FILL)] {
                rig.mc.unrecorded.store(false, Ordering::Relaxed);
                measured_reply(rig, measured);
                rig.prompt();
                rides_bring_a_view(rig, 1);
            }
            clear_turn_note(&live).await;
            let with = live.step(&system, &tools).await;
            let without = cleared.step(&system, &tools).await;
            assert_eq!(
                with.estimate, without.estimate,
                "the cleared note no longer counts"
            );
            assert_eq!(
                newest(&live, "compaction.ride")["request_tokens"],
                newest(&cleared, "compaction.ride")["request_tokens"],
                "the cleared note is removed from the measured anchor: {shape:?}/{mode}"
            );
            let after = entries_page(&live).await;
            assert_eq!(
                &after.as_array().unwrap()[..page.as_array().unwrap().len()],
                page.as_array().unwrap(),
                "clearing preserves the original entries"
            );
        }
    }
}
