//! When a view that changes the prefix of signed reasoning may apply on OpenCode. It
//! waits while the run that wrote the reasoning is going (a steer or a prompt queued
//! while busy joins that run). At the first step of the next run it applies, stripping
//! that reasoning, unless the request still carries forward reasoning the step's model
//! is not known to accept stripped and the view keeps that message; then it is refused.
use super::*;
use serde_json::json;
use thalamus_runner_core::compaction::{
    contract::{
        lineage::MessageRef,
        view::{CompactionView, ViewRange},
    },
    plan::{build, PlanInput},
    PlanOutcome, SignedPolicy,
};

const OPUS: &str = "claude-opus-5-5";
/// An Anthropic model no live check has measured.
const UNLISTED: &str = "claude-opus-4-5";

fn user(id: &str, model: &str) -> Value {
    json!({"info":{"id":id,"role":"user","model":{"providerID":"anthropic","modelID":model}},
        "parts":[{"type":"text","text":"do it"}]})
}

/// An assistant step with signed reasoning and a tool call in `status`, finished as
/// `finish` (absent when `None`).
fn step(id: &str, finish: Option<&str>, status: &str) -> Value {
    let mut message = json!({"info":{"id":id,"role":"assistant","time":{"completed":2}},
    "parts":[
        {"type":"step-start"},
        {"type":"reasoning","text":"plan","metadata":{"anthropic":{"signature":"sig"}}},
        {"type":"tool","callID":format!("call_{id}"),"tool":"read",
         "state":{"status":status,"input":{},"output":"out","error":"Tool execution aborted",
                  "metadata":{"interrupted":status == "error"}}},
    ]});
    if let Some(finish) = finish {
        message["info"]["finish"] = json!(finish);
    }
    message
}

/// An assistant step that answered in text after signed reasoning, ending its run.
fn answer(id: &str) -> Value {
    json!({"info":{"id":id,"role":"assistant","finish":"stop","time":{"completed":2}},
    "parts":[
        {"type":"reasoning","text":"done","metadata":{"anthropic":{"signature":"sig"}}},
        {"type":"text","text":"finished"},
    ]})
}

/// A step OpenCode's abort cleanup ended: aborted, its call marked interrupted.
fn aborted(id: &str) -> Value {
    let mut message = step(id, None, "error");
    message["info"]["error"] = json!({"name":"MessageAbortedError","data":{"message":"Aborted"}});
    message
}

fn numbered(messages: Vec<Value>) -> Vec<(u64, Value)> {
    messages
        .into_iter()
        .enumerate()
        .map(|(n, message)| (n as u64, message))
        .collect()
}

/// The planner's answer for a view that replaces the first entry, so every signed
/// reasoning after it sees its prefix change.
fn outcome(entries: &[(u64, Value)]) -> PlanOutcome {
    let transcript = transcript(entries, &[]);
    let last = transcript.last().unwrap();
    let view = CompactionView::new(
        "a".repeat(32),
        1,
        "lineage",
        MessageRef {
            ordinal: last.ordinal,
            mid: last.mid.clone(),
        },
        vec![
            ViewRange::replace(0, 1, "[]"),
            ViewRange::keep(1, last.ordinal + 1),
        ],
    );
    build(PlanInput {
        transcript: &transcript,
        view: &view,
        previous: &Plan::default(),
        harness: &OpenCode,
        signed_policy: SignedPolicy::StripCompletedOrDefer,
    })
}

/// The `(message, part)` pairs a ready plan strips as companions.
fn strips(outcome: &PlanOutcome) -> Vec<(String, String)> {
    let PlanOutcome::Ready {
        plan,
        companion: true,
    } = outcome
    else {
        panic!("expected a plan with strip companions, got {outcome:?}");
    };
    plan.edits
        .iter()
        .filter_map(|edit| match edit {
            Edit::RemovePart { mid, part } => Some((mid.clone(), part.clone())),
            _ => None,
        })
        .collect()
}

/// A steer is a user message OpenCode stores inside the running run, as is a prompt
/// sent while the session is busy: the run's loop picks it up at its next step. The
/// reasoning of the run's final assistant message, which asked for tools, is never
/// stripped; the view waits.
#[test]
fn a_steer_mid_loop_defers_the_view_and_strips_nothing() {
    let cases = [
        vec![
            user("u1", OPUS),
            step("a1", Some("tool-calls"), "completed"),
            user("steer", OPUS),
        ],
        // A provider that reports `stop` while the step holds a tool call: OpenCode's
        // loop still runs on.
        vec![
            user("u1", OPUS),
            step("a1", Some("stop"), "completed"),
            user("steer", OPUS),
        ],
        // A step still streaming, with no finish yet.
        vec![
            user("u1", OPUS),
            step("a1", None, "running"),
            user("steer", OPUS),
        ],
        vec![
            user("u1", OPUS),
            step("a1", Some("tool-calls"), "completed"),
            user("steer", OPUS),
            step("a2", Some("tool-calls"), "completed"),
            user("queued", OPUS),
        ],
    ];
    for messages in cases {
        let entries = numbered(messages);
        let transcript = transcript(&entries, &[]);
        assert!(
            transcript.iter().all(|entry| !entry.completed_turn),
            "{entries:?}"
        );
        assert_eq!(outcome(&entries), PlanOutcome::Deferred, "{entries:?}");
    }
}

/// A send the runner delivered inside a tool result rides in the run that carried it,
/// even when its entry is stored after that run's later steps: it starts no run, so
/// only the next prompt ends the deferral.
#[test]
fn a_delivered_send_starts_no_run() {
    let send = json!({"info":{"id":"send","role":"user","thalamus_delivery":{"send_id":"s","mode":"tool_result","call_key":"call_a1"}},
        "parts":[{"type":"text","text":"steer"}]});
    let run = vec![
        user("u1", OPUS),
        step("a1", Some("tool-calls"), "completed"),
        answer("a2"),
        send,
    ];
    assert_eq!(outcome(&numbered(run.clone())), PlanOutcome::Deferred);
    let mut next = run;
    next.push(user("u2", OPUS));
    assert_eq!(
        strips(&outcome(&numbered(next))),
        [("a1".into(), "1".into()), ("a2".into(), "0".into())]
    );
}

/// A run that answered in text has ended, so the next prompt starts a new run. At that
/// run's first step every earlier turn has completed: the view applies, with its signed
/// reasoning stripped, whatever the step's model.
#[test]
fn the_next_runs_first_step_applies_with_strips() {
    for model in [OPUS, UNLISTED, "unplaceable"] {
        let entries = numbered(vec![
            user("u1", model),
            step("a1", Some("tool-calls"), "completed"),
            user("steer", model),
            answer("a2"),
            user("u2", model),
        ]);
        let transcript = transcript(&entries, &[]);
        assert!(transcript[..4].iter().all(|entry| entry.completed_turn));
        assert!(transcript.iter().all(|entry| !entry.keep_signed));
        assert_eq!(
            strips(&outcome(&entries)),
            [("a1".into(), "1".into()), ("a2".into(), "0".into())],
            "{model}"
        );
    }
}

/// A run aborted mid tool call has ended; the next prompt starts a new run, yet
/// OpenCode still sends the aborted step with its call and an error result
/// (`session/message-v2.ts:258-266`, `338-373`), so the request carries that call
/// forward. Its reasoning is stripped only when the step's model is known to accept
/// that; otherwise the view is refused at this first step, never deferred again.
#[test]
fn abort_then_new_prompt_follows_the_models_answer() {
    for (model, accepts) in [(OPUS, true), ("claude-haiku-5-5", true), (UNLISTED, false)] {
        let entries = numbered(vec![user("u1", model), aborted("a1"), user("u2", model)]);
        let transcript = transcript(&entries, &[]);
        assert!(transcript[1].completed_turn, "{model}");
        assert_eq!(transcript[1].keep_signed, !accepts, "{model}");
        let outcome = outcome(&entries);
        if accepts {
            assert_eq!(strips(&outcome), [("a1".into(), "1".into())]);
        } else {
            assert_eq!(outcome, PlanOutcome::Refused("provider_constraint"));
        }
    }
    // Before the new prompt the aborted run's reasoning is still the newest turn's: the
    // view waits for the deadline.
    let entries = numbered(vec![user("u1", UNLISTED), aborted("a1")]);
    assert_eq!(outcome(&entries), PlanOutcome::Deferred);
    // OpenCode does not send an aborted step holding only reasoning, nor a step that
    // failed with any other error, so no call is carried forward and the step's
    // reasoning strips like any completed turn's.
    let mut bare = aborted("a1");
    bare["parts"].as_array_mut().unwrap().truncate(2);
    let mut failed = step("a1", None, "error");
    failed["info"]["error"] = json!({"name":"APIError","data":{"message":"overloaded"}});
    for unsent in [bare, failed] {
        let entries = numbered(vec![user("u1", UNLISTED), unsent, user("u2", UNLISTED)]);
        assert_eq!(strips(&outcome(&entries)), [("a1".into(), "1".into())]);
    }
}

/// The answer is keyed by the exact model the step names, with OpenCode's provider
/// prefix: only a model a live check measured gets yes.
#[test]
fn only_a_measured_model_accepts_a_strip_of_reasoning_carried_forward() {
    for model in [
        "anthropic/claude-opus-5-5",
        "anthropic/claude-sonnet-5-5",
        "anthropic/claude-fable-5-1",
        "anthropic/claude-haiku-5-5",
    ] {
        assert!(strips_open_tool_reasoning(model), "{model}");
    }
    for model in [
        "anthropic/claude-opus-5-5-20261022",
        "anthropic/claude-sonnet-4-5",
        "anthropic/fable-5-1",
        "anthropic/claude-opus-4-5",
        "claude-opus-5-5",
        "openrouter/anthropic/claude-opus-5-5",
        "amazon-bedrock/claude-opus-5-5",
        "google/gemini-3-pro",
        "openai/gpt-5",
        "",
    ] {
        assert!(!strips_open_tool_reasoning(model), "{model}");
    }
}

/// At an aborted run's next prompt, on a model not known to accept the strip, a view
/// that replaces the aborted step as a whole applies: its reasoning goes together with
/// the call and result that needed it, and nothing is stripped. A view that changes
/// only what precedes the step keeps the message but not its reasoning, and is refused.
#[test]
fn a_view_covering_the_carried_step_applies_where_a_strip_is_refused() {
    let entries = numbered(vec![
        user("u1", UNLISTED),
        aborted("a1"),
        user("u2", UNLISTED),
    ]);
    let transcript = transcript(&entries, &[]);
    assert!(transcript[1].keep_signed);
    let view = |ranges| {
        CompactionView::new(
            "a".repeat(32),
            1,
            "lineage",
            MessageRef {
                ordinal: 2,
                mid: "u2".into(),
            },
            ranges,
        )
    };
    let plan = |view: &CompactionView| {
        build(PlanInput {
            transcript: &transcript,
            view,
            previous: &Plan::default(),
            harness: &OpenCode,
            signed_policy: SignedPolicy::StripCompletedOrDefer,
        })
    };
    let covering = view(vec![ViewRange::replace(0, 2, "[]"), ViewRange::keep(2, 3)]);
    let PlanOutcome::Ready {
        plan: ready,
        companion,
    } = plan(&covering)
    else {
        panic!("a view replacing the carried step must apply");
    };
    assert!(!companion);
    assert!(!ready
        .edits
        .iter()
        .any(|edit| matches!(edit, Edit::RemovePart { .. })));
    let before = view(vec![ViewRange::replace(0, 1, "[]"), ViewRange::keep(1, 3)]);
    assert_eq!(plan(&before), PlanOutcome::Refused("provider_constraint"));
}
