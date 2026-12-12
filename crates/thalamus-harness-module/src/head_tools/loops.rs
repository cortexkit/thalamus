//! Detect polling loops by counting consecutive calls with the same tool, arguments
//! and result. A call clears the streak if it carries the same step ID as the
//! previous call or is admitted while another call is still running.
use super::{durable, HeadTools};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

pub(crate) const NEVER_EXECUTED: &str = "not_executed";
const LIMIT: u8 = 20;
const GUIDE_AT: u8 = 3;

#[derive(Default)]
pub(super) struct ToolLoops(Mutex<BTreeMap<String, RunStreak>>);

type RunStreak = (String, Arc<Mutex<Streak>>);

#[derive(PartialEq, Eq)]
struct Call {
    name: String,
    arguments: String,
}

struct ResultCount {
    call: Call,
    step: Option<String>,
    answer: [u8; 32],
    count: u8,
}

#[derive(Default)]
struct Streak {
    previous: Option<ResultCount>,
    in_flight: usize,
    blocked: bool,
    overlap: bool,
}

pub(super) struct Ticket {
    streak: Arc<Mutex<Streak>>,
    call: Option<Call>,
    step: Option<String>,
}

impl Ticket {
    pub(super) fn answered(mut self, result: &mut Value) {
        let call = self.call.take().expect("an unanswered ticket");
        let mut streak = self.streak.lock().unwrap();
        let serial = !streak.overlap;
        streak.in_flight -= 1;
        if !serial {
            return;
        }
        // The guidance is for the model, not part of the provider's answer identity.
        let answer =
            Sha256::digest(serde_json::to_vec(result).expect("tool result is JSON")).into();
        let count = streak.previous.as_ref().map_or(1, |previous| {
            if previous.call == call && previous.answer == answer {
                previous.count + 1
            } else {
                1
            }
        });
        if count >= GUIDE_AT {
            add_guidance(result, &call.name);
        }
        streak.previous = Some(ResultCount {
            call,
            step: self.step.take(),
            answer,
            count,
        });
    }
}

fn add_guidance(outcome: &mut Value, tool: &str) {
    let guidance = || {
        format!(
            "\n\nTool repetition guidance: You called `{tool}` with the same arguments 3 times in a row. \
             Repeating it is unlikely to help. Change your approach: use different arguments or another tool, \
             or answer with what you have."
        )
    };
    let append = |text: &mut Value| {
        let mut noted = text.as_str().expect("the result has text").to_owned();
        noted.push_str(&guidance());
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
                parts.push(json!({"type":"text", "text":guidance()}));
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
            streak.previous = None;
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
    ) -> Result<Option<Ticket>, String> {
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
                (None, Some((known, state))) if state.lock().unwrap().blocked => {
                    return Err(known.clone())
                }
                (None, _) => return Ok(None),
            }
        };
        let mut streak = state.lock().unwrap();
        if step.is_some()
            && streak
                .previous
                .as_ref()
                .is_some_and(|previous| previous.step.as_deref() == step)
        {
            streak.previous = None;
        }
        if streak.blocked
            || streak
                .previous
                .as_ref()
                .is_some_and(|previous| previous.call == call && previous.count == LIMIT - 1)
        {
            streak.blocked = true;
            return Err(run);
        }
        streak.overlap = streak.in_flight != 0;
        if streak.overlap {
            streak.previous = None;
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
            Err(run) => {
                let code = cortexkit_role_llm_runner::errors::provider_codes::TOOL_LOOP;
                self.runner
                    .end_guarded_run(reference, &run, code)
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

    fn start(loops: &ToolLoops, step: &str, args: Value) -> Result<Option<Ticket>, String> {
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
}
