//! Detect repeated cycles of calls with the same tools, arguments and results.
//! A call clears the history if it carries the same step ID as the previous call
//! or is admitted while another call is still running.
use super::{durable, HeadTools};
use crate::native_tools::result_intake::answer_digest;
use serde_json::{json, Value};
use std::collections::{BTreeMap, VecDeque};
use std::sync::{Arc, Mutex};

pub(crate) const NEVER_EXECUTED: &str = "not_executed";
const MAX_PERIOD: usize = 8;
const STOP_AT: usize = 19;
const GUIDE_AT: usize = 3;
const WINDOW: usize = STOP_AT * MAX_PERIOD;
const GUIDANCE_PREFIX: &str = "\n\nTool repetition guidance: ";

#[derive(Default)]
pub(super) struct ToolLoops(Mutex<BTreeMap<String, RunStreak>>);

type RunStreak = (String, Arc<Mutex<Streak>>);

#[derive(PartialEq, Eq)]
struct Call {
    name: String,
    arguments: String,
}

#[derive(PartialEq, Eq)]
struct Entry {
    call: Call,
    answer: [u8; 32],
}

#[derive(Default)]
struct Streak {
    entries: VecDeque<Entry>,
    previous_step: Option<String>,
    in_flight: usize,
    blocked_period: Option<usize>,
    overlap: bool,
}

impl Streak {
    fn clear(&mut self) {
        self.entries.clear();
        self.previous_step = None;
    }

    fn matching_period(&self, repeats: usize, next_call: Option<&Call>) -> Option<usize> {
        let len = self.entries.len();
        (1..=MAX_PERIOD).find(|&period| {
            let Some(start) = len.checked_sub(repeats * period) else {
                return false;
            };
            let next = len - period;
            next_call.is_none_or(|call| *call == self.entries[next].call)
                && (start..next).all(|i| self.entries[i] == self.entries[i + period])
        })
    }
}

pub(super) struct Ticket {
    streak: Arc<Mutex<Streak>>,
    call: Option<Call>,
    step: Option<String>,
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
        let serial = !streak.overlap;
        streak.in_flight -= 1;
        if !serial {
            return;
        }
        // The guidance is for the model, not part of the provider's answer identity.
        let answer = digest.unwrap_or_else(|| answer_digest(result));
        if streak.entries.len() == WINDOW {
            streak.entries.pop_front();
        }
        streak.entries.push_back(Entry { call, answer });
        streak.previous_step = self.step.take();
        let period = streak.matching_period(GUIDE_AT, None);
        if period.is_none() {
            return;
        }
        let mut noted = result.clone();
        match period {
            Some(1) => add_guidance(&mut noted, &streak.entries.back().unwrap().call.name),
            Some(period) => append_guidance(
                &mut noted,
                &format!(
                    "{GUIDANCE_PREFIX}You made the same {period} tool calls with the same arguments in the same order 3 times in a row, and got the same results. \
                     Repeating them is unlikely to help. Change your approach: use different arguments or another tool, or answer with what you have."
                ),
            ),
            None => {}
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
    ) -> Result<Option<Ticket>, (String, usize)> {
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
                    return match state.lock().unwrap().blocked_period {
                        Some(period) => Err((known.clone(), period)),
                        None => Ok(None),
                    };
                }
                (None, _) => return Ok(None),
            }
        };
        let mut streak = state.lock().unwrap();
        if let Some(period) = streak.blocked_period {
            return Err((run, period));
        }
        streak.overlap = streak.in_flight != 0;
        if streak.overlap || (step.is_some() && streak.previous_step.as_deref() == step) {
            streak.clear();
        }
        if let Some(period) = streak.matching_period(STOP_AT, Some(&call)) {
            streak.blocked_period = Some(period);
            return Err((run, period));
        }
        streak.in_flight += 1;
        Ok(Some(Ticket {
            streak: state.clone(),
            call: Some(call),
            step: step.map(str::to_owned),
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
            Err((run, period)) => {
                let code = cortexkit_role_llm_runner::errors::provider_codes::TOOL_LOOP;
                self.runner
                    .end_tool_loop_run(reference, &run, period)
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
    ) -> Result<Option<Ticket>, (String, usize)> {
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
        assert!(matches!(start(&loops, "75", json!(1)), Err((_, 2))));
        // A follow-up without an active run still reports the original period.
        assert!(matches!(
            loops.admit("session", None, None, call(json!(0))),
            Err((_, 2))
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
        assert!(matches!(start(&loops, "20", json!({})), Err((_, 1))));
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
                assert!(matches!(start(&loops, "115", json!("A")), Err((_, 6))));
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
                .entries
                .len(),
            152
        );
        assert!(matches!(start(&loops, "161", json!(1)), Err((_, 8))));
    }
}
