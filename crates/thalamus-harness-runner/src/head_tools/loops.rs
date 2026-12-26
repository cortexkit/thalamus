//! Detect repeated cycles of calls with the same tools, arguments and results.
//!
//! The calls that a model makes at once, in one step, are one round, whatever order they run
//! in: a model that reads the same five files again and again asks for them in one step. A call
//! without a step ID belongs to the round whose calls still run. A call of another step that
//! starts while calls run clears the history, because its place in the order isn't known.
use super::{durable, HeadTools};
use crate::native_tools::result_intake::answer_digest;
use crate::runner::cut_steps::ToolCycle;
use serde_json::{json, Value};
use std::collections::{BTreeMap, VecDeque};
use std::sync::{Arc, Mutex};

pub(crate) const NEVER_EXECUTED: &str = "not_executed";
const MAX_PERIOD: usize = 8;
const STOP_AT: usize = 19;
const GUIDE_AT: usize = 3;
const WINDOW: usize = (STOP_AT + 1) * MAX_PERIOD;
const GUIDANCE_PREFIX: &str = "\n\nTool repetition guidance: ";

#[derive(Default)]
pub(super) struct ToolLoops(Mutex<BTreeMap<String, RunStreak>>);

type RunStreak = (String, Arc<Mutex<Streak>>);

#[derive(Clone, PartialEq, Eq, PartialOrd, Ord)]
struct Call {
    name: String,
    arguments: String,
}

#[derive(Clone, PartialEq, Eq, PartialOrd, Ord)]
struct Entry {
    call: Call,
    answer: [u8; 32],
}

/// The answered calls of one step, sorted.
type Round = Vec<Entry>;

#[derive(Default)]
struct Streak {
    /// The finished rounds.
    rounds: VecDeque<Round>,
    /// The round that calls still join: its step, its calls as they were let in, and those
    /// that are answered.
    step: Option<String>,
    asked: Vec<Call>,
    answered: Round,
    /// Tells the current round from the ones before it that a late answer may belong to.
    round: u64,
    in_flight: usize,
    /// The cycle that ended the run.
    blocked: Option<ToolCycle>,
}

impl Streak {
    fn clear(&mut self) {
        self.rounds.clear();
        self.begin(None);
    }

    fn begin(&mut self, step: Option<&str>) {
        self.step = step.map(str::to_owned);
        self.asked.clear();
        self.answered.clear();
        self.round += 1;
    }

    /// Whether a call of `step` belongs to the round that is open.
    fn joins(&self, step: Option<&str>) -> bool {
        !self.asked.is_empty()
            && self.step.as_deref() == step
            && (step.is_some() || self.in_flight != 0)
    }

    /// Put the finished round behind the others and open the one of `step`.
    fn next(&mut self, step: Option<&str>) {
        let mut finished = std::mem::take(&mut self.answered);
        if !finished.is_empty() {
            finished.sort();
            if self.rounds.len() == WINDOW {
                self.rounds.pop_front();
            }
            self.rounds.push_back(finished);
        }
        self.begin(step);
    }

    /// The shortest cycle that `rounds` end with `repeats` times: its rounds and its calls.
    fn cycle(rounds: &[&Round], repeats: usize) -> Option<(usize, usize)> {
        let len = rounds.len();
        let period = (1..=MAX_PERIOD).find(|&period| {
            len.checked_sub(repeats * period)
                .is_some_and(|start| (start..len - period).all(|i| rounds[i] == rounds[i + period]))
        })?;
        let calls = rounds[len - period..].iter().map(|round| round.len()).sum();
        Some((period, calls))
    }

    /// The cycle that has run [`STOP_AT`] times, if `call` begins it again.
    ///
    /// Calls are let in one by one, so nobody knows yet what else its step asks for. A round of
    /// several calls could be the known ones and a new one, so it is let run once more: only
    /// when that was the same again, and the next step begins like it, does the run end. That
    /// step could still have asked for something new after its first call, but somewhere this
    /// has to end.
    fn stops(&self, call: &Call) -> Option<ToolCycle> {
        if !self.asked.is_empty() {
            return None;
        }
        let rounds: Vec<_> = self.rounds.iter().collect();
        [STOP_AT, STOP_AT + 1].into_iter().find_map(|repeats| {
            let (period, calls) = Self::cycle(&rounds, repeats)?;
            let next = rounds[rounds.len() - period];
            let enough = next.len() == 1 || repeats > STOP_AT;
            (enough && next.iter().any(|entry| entry.call == *call)).then_some(ToolCycle {
                rounds: period,
                calls,
                repeats,
            })
        })
    }

    /// The cycle that the open round ends for the third time or later, once each of its calls is
    /// answered: its rounds and its calls.
    fn repeats(&self) -> Option<(usize, usize)> {
        if self.in_flight != 0 {
            return None;
        }
        let mut open = self.answered.clone();
        open.sort();
        let rounds: Vec<_> = self.rounds.iter().chain([&open]).collect();
        Self::cycle(&rounds, GUIDE_AT)
    }
}

pub(super) struct Ticket {
    streak: Arc<Mutex<Streak>>,
    call: Option<Call>,
    round: u64,
}

impl Ticket {
    #[cfg(test)]
    fn answered(self, result: &mut Value) {
        self.answered_within(result, None, |_| true);
    }

    /// Record the call's answer and add guidance to one that ends a third repetition.
    /// Guidance is left out when `host_passes` refuses the longer answer: its host would
    /// shorten the whole result again, and could remove the runner's own cut note.
    /// `digest` stands for a result that names the file with its whole text, which is another
    /// one for each call ([`crate::native_tools::Intake::unnamed_digest`]).
    pub(super) fn answered_within(
        mut self,
        result: &mut Value,
        digest: Option<[u8; 32]>,
        host_passes: impl FnOnce(&Value) -> bool,
    ) {
        let call = self.call.take().expect("an unanswered ticket");
        let mut streak = self.streak.lock().unwrap();
        streak.in_flight -= 1;
        if streak.round != self.round {
            return;
        }
        // The guidance is for the model, not part of the provider's answer identity.
        let answer = digest.unwrap_or_else(|| answer_digest(result));
        let tool = call.name.clone();
        streak.answered.push(Entry { call, answer });
        let Some((period, calls)) = streak.repeats() else {
            return;
        };
        // The calls of one step are the same in any order.
        let order = if period > 1 { " in the same order" } else { "" };
        let mut noted = result.clone();
        if calls == 1 {
            add_guidance(&mut noted, &tool);
        } else {
            append_guidance(
                &mut noted,
                &format!(
                    "{GUIDANCE_PREFIX}You made the same {calls} tool calls with the same arguments{order} 3 times in a row, and got the same results. \
                     Repeating them is unlikely to help. Change your approach: use different arguments or another tool, or answer with what you have."
                ),
            );
        }
        if host_passes(&noted) {
            *result = noted;
        }
    }
}

fn add_guidance(outcome: &mut Value, tool: &str) {
    append_guidance(
        outcome,
        &format!(
            "{GUIDANCE_PREFIX}You called `{tool}` with the same arguments 3 times in a row. \
             Repeating it is unlikely to help. Change your approach: use different arguments or another tool, \
             or answer with what you have."
        ),
    );
}

fn append_guidance(outcome: &mut Value, guidance: &str) {
    let append = |text: &mut Value| {
        let mut noted = text.as_str().expect("the result has text").to_owned();
        noted.push_str(guidance);
        *text = Value::String(noted);
    };
    match outcome["outcome"].as_str() {
        Some("completed") => {
            let result = &mut outcome["result"];
            if result.is_string() {
                append(result);
            } else if result["output"].is_string() {
                append(&mut result["output"]);
            } else if let Some(parts) = result.get_mut("content").and_then(Value::as_array_mut) {
                parts.push(json!({"type":"text", "text":guidance}));
            }
        }
        // Hosts render the provider error's message, but may replace infrastructure
        // messages. Other results have no text slot to append to without changing shape.
        Some("provider_error") if outcome["message"].is_string() => append(&mut outcome["message"]),
        _ => {}
    }
}

impl Drop for Ticket {
    fn drop(&mut self) {
        if self.call.is_some() {
            let mut streak = self.streak.lock().unwrap();
            streak.in_flight -= 1;
            streak.clear();
        }
    }
}

impl ToolLoops {
    pub(super) fn forget(&self, reference: &str) {
        self.0.lock().unwrap().remove(reference);
    }

    fn admit(
        &self,
        reference: &str,
        run: Option<&str>,
        step: Option<&str>,
        call: Call,
    ) -> Result<Option<Ticket>, (String, ToolCycle)> {
        let (run, state) = {
            let mut sessions = self.0.lock().unwrap();
            let known = sessions.get(reference);
            match (run, known) {
                (Some(run), Some((known, state))) if run == known => (known.clone(), state.clone()),
                (Some(run), _) => {
                    let state = Arc::<Mutex<Streak>>::default();
                    sessions.insert(reference.to_owned(), (run.to_owned(), state.clone()));
                    (run.to_owned(), state)
                }
                (None, Some((known, state))) => {
                    return match state.lock().unwrap().blocked {
                        Some(cycle) => Err((known.clone(), cycle)),
                        None => Ok(None),
                    };
                }
                (None, _) => return Ok(None),
            }
        };
        let mut streak = state.lock().unwrap();
        if let Some(cycle) = streak.blocked {
            return Err((run, cycle));
        }
        if !streak.joins(step) {
            if streak.in_flight == 0 {
                streak.next(step);
            } else {
                // No round has the number 0, so the answer of this call isn't counted.
                streak.clear();
                streak.in_flight += 1;
                return Ok(Some(Ticket {
                    streak: state.clone(),
                    call: Some(call),
                    round: 0,
                }));
            }
        }
        if let Some(cycle) = streak.stops(&call) {
            streak.blocked = Some(cycle);
            return Err((run, cycle));
        }
        streak.asked.push(call.clone());
        streak.in_flight += 1;
        Ok(Some(Ticket {
            streak: state.clone(),
            call: Some(call),
            round: streak.round,
        }))
    }
}

impl HeadTools {
    pub(super) fn begin_loop_call(
        &self,
        reference: &str,
        name: &str,
        args: &Value,
        step: Option<&str>,
    ) -> Result<Option<Ticket>, Value> {
        let current = self.runner.active_run_id(reference);
        match self.loops.admit(
            reference,
            current.as_deref(),
            step,
            Call {
                name: name.to_owned(),
                arguments: durable::args_digest(args),
            },
        ) {
            Ok(ticket) => Ok(ticket),
            Err((run, cycle)) => {
                let code = cortexkit_role_llm_runner::errors::provider_codes::TOOL_LOOP;
                self.runner
                    .end_tool_loop_run(reference, &run, cycle)
                    .map_err(|_| json!({"accepted":false,"reason":"shim_unavailable"}))?;
                Err(
                    json!({"accepted":false,"reason":NEVER_EXECUTED,"step_asks":code,"run_over":true}),
                )
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn call(these: Value) -> Call {
        Call {
            name: "poll".into(),
            arguments: durable::args_digest(&these),
        }
    }

    fn start(
        loops: &ToolLoops,
        step: &str,
        args: Value,
    ) -> Result<Option<Ticket>, (String, ToolCycle)> {
        loops.admit("session", Some("run"), Some(step), call(args))
    }

    const NOTE: &str = "\n\nTool repetition guidance: You called `poll` with the same arguments 3 times in a row. Repeating it is unlikely to help. Change your approach: use different arguments or another tool, or answer with what you have.";

    #[test]
    fn tool_loop_guidance_starts_on_the_third_result_and_survives_until_stop() {
        let loops = ToolLoops::default();
        for n in 1..20 {
            let mut answer = json!({"outcome":"completed","result":"same"});
            start(&loops, &n.to_string(), json!({"a":1,"b":2}))
                .unwrap()
                .unwrap()
                .answered(&mut answer);
            let expected = if n < 3 {
                "same".into()
            } else {
                format!("same{NOTE}")
            };
            assert_eq!(answer["result"], expected, "call {n}");
        }
        assert!(start(&loops, "20", json!({"b":2,"a":1})).is_err());
    }

    #[test]
    fn tool_loop_guidance_resumes_at_three_after_a_different_call_or_result() {
        let loops = ToolLoops::default();
        for (group, (args, text)) in [(1, "same"), (2, "same"), (2, "changed")]
            .into_iter()
            .enumerate()
        {
            for n in 1..=3 {
                let mut answer = json!({"outcome":"completed","result":{"output":text}});
                start(&loops, &format!("{group}/{n}"), json!({"a":args}))
                    .unwrap()
                    .unwrap()
                    .answered(&mut answer);
                assert_eq!(
                    answer["result"]["output"],
                    format!("{text}{}", if n < 3 { "" } else { NOTE })
                );
            }
        }
    }

    #[test]
    fn tool_loop_guidance_keeps_error_and_unrendered_shapes() {
        let mut error =
            json!({"outcome":"provider_error","message":"refused","code":"denied","detail":{}});
        add_guidance(&mut error, "poll");
        assert_eq!(
            error,
            json!({"outcome":"provider_error","message":format!("refused{NOTE}"),"code":"denied","detail":{}})
        );

        let loops = ToolLoops::default();
        let raw = json!({"outcome":"completed","result":{"ok":true}});
        for n in 1..20 {
            let mut answer = raw.clone();
            start(&loops, &n.to_string(), json!({}))
                .unwrap()
                .unwrap()
                .answered(&mut answer);
            assert_eq!(answer.to_string(), raw.to_string());
        }
        assert!(start(&loops, "20", json!({})).is_err());
    }

    #[test]
    fn tool_loop_guidance_is_left_out_when_the_host_would_shorten_the_result() {
        let loops = ToolLoops::default();
        let raw = json!({"outcome":"completed","result":"same"});
        for n in 1..=4 {
            let mut answer = raw.clone();
            start(&loops, &n.to_string(), json!({}))
                .unwrap()
                .unwrap()
                .answered_within(&mut answer, None, |noted| {
                    assert_ne!(*noted, raw, "only a longer answer is checked");
                    n == 4
                });
            // The repetition is still counted, so later guidance and the stop still come.
            let expected = if n < 4 {
                "same".into()
            } else {
                format!("same{NOTE}")
            };
            assert_eq!(answer["result"], expected, "call {n}");
        }
    }

    #[test]
    fn tool_loop_a_different_result_resets_the_streak() {
        let loops = ToolLoops::default();
        for n in 0..18 {
            start(&loops, &n.to_string(), json!({"a":1,"b":2}))
                .unwrap()
                .unwrap()
                .answered(&mut json!("first"));
        }
        for n in 18..37 {
            start(&loops, &n.to_string(), json!({"b":2,"a":1}))
                .unwrap()
                .unwrap()
                .answered(&mut json!("changed"));
        }
        assert!(start(&loops, "37", json!({"a":1,"b":2})).is_err());
        assert!(loops
            .admit(
                "session",
                Some("new run"),
                Some("38"),
                call(json!({"a":1,"b":2}))
            )
            .is_ok());
    }

    #[test]
    fn tool_loop_siblings_and_overlaps_do_not_build_a_streak() {
        let loops = ToolLoops::default();
        let raw = json!({"outcome":"completed","result":"same"});
        for n in 0..18 {
            start(&loops, &n.to_string(), json!({}))
                .unwrap()
                .unwrap()
                .answered(&mut raw.clone());
        }
        let first = start(&loops, "18", json!({})).unwrap().unwrap();
        let overlap = start(&loops, "19", json!({})).unwrap().unwrap();
        for ticket in [overlap, first] {
            let mut answer = raw.clone();
            ticket.answered(&mut answer);
            assert_eq!(answer, raw);
        }
        for n in ["after-overlap", "20"] {
            let mut answer = raw.clone();
            start(&loops, n, json!({}))
                .unwrap()
                .unwrap()
                .answered(&mut answer);
            assert_eq!(answer, raw);
        }
        for _ in 0..25 {
            let mut answer = raw.clone();
            start(&loops, "20", json!({}))
                .unwrap()
                .unwrap()
                .answered(&mut answer);
            assert_eq!(answer, raw);
        }
        assert!(start(&loops, "21", json!({})).is_ok());
    }

    #[test]
    fn tool_loop_five_call_cycle_notes_from_fifteen_and_refuses_call_96() {
        let loops = ToolLoops::default();
        for n in 1..=95 {
            let mut answer = json!({"outcome":"completed","result":"same"});
            start(&loops, &n.to_string(), json!((n - 1) % 5))
                .unwrap()
                .unwrap()
                .answered(&mut answer);
            let expected = if n < 15 {
                "same"
            } else {
                "same\n\nTool repetition guidance: You made the same 5 tool calls with the same arguments in the same order 3 times in a row, and got the same results. Repeating them is unlikely to help. Change your approach: use different arguments or another tool, or answer with what you have."
            };
            assert_eq!(answer["result"], expected, "call {n}");
        }
        assert!(start(&loops, "96", json!(0)).is_err());
    }

    #[test]
    fn tool_loop_one_different_answer_restarts_the_cycle_count() {
        let loops = ToolLoops::default();
        for n in 1..=74 {
            // The final answer of the eighteenth repetition breaks the cycle.
            let text = if n == 36 { "changed" } else { "same" };
            let mut answer = json!({"outcome":"completed","result":text});
            start(&loops, &n.to_string(), json!(n % 2))
                .unwrap()
                .unwrap()
                .answered(&mut answer);
            assert_eq!(
                answer["result"]
                    .as_str()
                    .unwrap()
                    .contains("same 2 tool calls"),
                (6..36).contains(&n) || n >= 42,
                "call {n}: {answer}"
            );
        }
        assert!(matches!(
            start(&loops, "75", json!(1)),
            Err((_, ToolCycle { calls: 2, .. }))
        ));
        // A follow-up without an active run still reports the original period.
        assert!(matches!(
            loops.admit("session", None, None, call(json!(0))),
            Err((_, ToolCycle { calls: 2, .. }))
        ));
    }

    #[test]
    fn tool_loop_prefers_period_one_when_both_calls_are_identical() {
        let loops = ToolLoops::default();
        for n in 1..=19 {
            let mut answer = json!({"outcome":"completed","result":"same"});
            start(&loops, &n.to_string(), json!({}))
                .unwrap()
                .unwrap()
                .answered(&mut answer);
            assert_eq!(
                answer["result"],
                format!("same{}", if n < 3 { "" } else { NOTE }),
                "call {n}"
            );
        }
        assert!(matches!(
            start(&loops, "20", json!({})),
            Err((_, ToolCycle { calls: 1, .. }))
        ));
    }

    /// A step whose calls run at once, and in another order each time, is one round.
    #[test]
    fn tool_loop_counts_the_calls_of_one_step_as_one_round() {
        for at_once in [true, false] {
            let loops = ToolLoops::default();
            for n in 1..=20 {
                let step = n.to_string();
                let mut files = ["A", "B", "C"];
                files.rotate_left(n % 3);
                let mut noted = 0;
                let mut answered = |ticket: Ticket| {
                    let mut answer = json!({"outcome":"completed","result":"same"});
                    ticket.answered(&mut answer);
                    let text = answer["result"].as_str().unwrap();
                    noted += usize::from(text.contains("the same 3 tool calls"));
                };
                let mut running = Vec::new();
                for file in files {
                    let ticket = start(&loops, &step, json!(file)).unwrap().unwrap();
                    if at_once {
                        running.push(ticket);
                    } else {
                        answered(ticket);
                    }
                }
                running.into_iter().rev().for_each(&mut answered);
                assert_eq!(noted, usize::from(n >= 3), "step {n}, at once: {at_once}");
            }
            assert!(matches!(
                start(&loops, "21", json!("C")),
                Err((_, ToolCycle { calls: 3, .. }))
            ));
        }
        // After 19 rounds a step asks for the known files first, and then for something new.
        let loops = ToolLoops::default();
        for n in 1..=30 {
            let new = (n >= 20).then(|| json!(["new", n]));
            let files = [json!("A"), json!("B")].into_iter().chain(new);
            for file in files {
                start(&loops, &n.to_string(), file)
                    .unwrap_or_else(|_| panic!("step {n} was ended before it was known"))
                    .unwrap()
                    .answered(&mut json!({"outcome":"completed","result":"same"}));
            }
        }
        let loops = ToolLoops::default();
        for n in 1..=40 {
            let step = n.to_string();
            let third = json!(["C", n]);
            for file in [json!("A"), json!("B"), third] {
                let mut answer = json!({"outcome":"completed","result":"same"});
                let ticket = start(&loops, &step, file).unwrap().unwrap();
                ticket.answered(&mut answer);
                assert_eq!(answer["result"], "same", "step {n}");
            }
        }
    }

    #[test]
    fn tool_loop_overlapping_cycles_never_note_or_stop() {
        let loops = ToolLoops::default();
        let raw = json!({"outcome":"completed","result":"same"});
        for n in 0..21 {
            let first = start(&loops, &format!("{n}/a"), json!("A"))
                .unwrap()
                .unwrap();
            let second = start(&loops, &format!("{n}/b"), json!("B"))
                .unwrap()
                .unwrap();
            for ticket in [first, second] {
                let mut answer = raw.clone();
                ticket.answered(&mut answer);
                assert_eq!(answer, raw);
            }
        }
    }

    #[test]
    fn tool_loop_overlap_clears_a_ready_stop_before_checking() {
        let loops = ToolLoops::default();
        let raw = json!({"outcome":"completed","result":"same"});
        for n in 1..=19 {
            start(&loops, &n.to_string(), json!("A"))
                .unwrap()
                .unwrap()
                .answered(&mut raw.clone());
        }
        let different = start(&loops, "20", json!("B")).unwrap().unwrap();
        let overlapping = start(&loops, "21", json!("A")).unwrap().unwrap();
        for ticket in [different, overlapping] {
            let mut answer = raw.clone();
            ticket.answered(&mut answer);
            assert_eq!(answer, raw);
        }
    }

    #[test]
    fn tool_loop_mixed_pairs_only_trip_when_the_whole_cycle_repeats() {
        let mixed = ["A", "B", "A", "B", "A", "C"];
        for stable in [false, true] {
            let loops = ToolLoops::default();
            for n in 1..=if stable { 114 } else { 126 } {
                let arg = mixed[(n - 1) % mixed.len()];
                let text = if !stable && arg == "C" {
                    n.to_string()
                } else {
                    "same".into()
                };
                let mut answer = json!({"outcome":"completed","result":text});
                start(&loops, &n.to_string(), json!(arg))
                    .unwrap()
                    .unwrap()
                    .answered(&mut answer);
                let rendered = answer["result"].as_str().unwrap();
                if stable && n >= 18 {
                    assert!(rendered.contains("same 6 tool calls"), "call {n}: {answer}");
                } else {
                    assert_eq!(rendered, text, "call {n}");
                }
            }
            if stable {
                assert!(matches!(
                    start(&loops, "115", json!("A")),
                    Err((_, ToolCycle { calls: 6, .. }))
                ));
            }
        }
    }

    #[test]
    fn tool_loop_window_keeps_exactly_enough_for_the_longest_cycle() {
        let loops = ToolLoops::default();
        for n in 1..=160 {
            let arg = if n <= 8 { n + 8 } else { n % 8 };
            start(&loops, &n.to_string(), json!(arg))
                .unwrap()
                .unwrap()
                .answered(&mut json!("same"));
        }
        assert_eq!(
            loops.0.lock().unwrap()["session"]
                .1
                .lock()
                .unwrap()
                .rounds
                .len(),
            160
        );
        assert!(matches!(
            start(&loops, "161", json!(1)),
            Err((_, ToolCycle { calls: 8, .. }))
        ));
    }
}
