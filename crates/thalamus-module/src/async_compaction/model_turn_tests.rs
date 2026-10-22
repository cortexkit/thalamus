//! When a view that changes the prefix of signed thinking may apply on the gateway: a
//! Claude Code turn runs from the user's prompt until the model answers without
//! calling a tool. Text that rides with tool results (a steered reminder, Claude
//! Code's own system reminder) continues the turn and does not end a deferral.
use super::*;
use serde_json::json;
use thalamus_runner_core::compaction::{
    contract::{
        lineage::MessageRef,
        view::{CompactionView, ViewRange},
    },
    plan::{build, PlanInput},
    PlanOutcome,
};

/// A request on a model whose signed thinking is bound to the history before it, with
/// a thinking mode that accepts Anthropic's `drop_block` control: when that history
/// changes, the server drops the stale thinking block instead of rejecting the request.
const BODY: &[u8] =
    br#"{"model":"claude-opus-5-5","max_tokens":16,"thinking":{"type":"adaptive"},"messages":[]}"#;

fn prompt(text: &str) -> Value {
    json!({"role":"user","content":[{"type":"text","text":text}]})
}

fn call(id: &str) -> Value {
    json!({"role":"assistant","content":[
        {"type":"thinking","thinking":"plan","signature":"sig"},
        {"type":"tool_use","id":id,"name":"read","input":{}}]})
}

/// The user message answering call `id`, with `text` riding along when given.
fn results(id: &str, text: Option<&str>) -> Value {
    let mut content = vec![json!({"type":"tool_result","tool_use_id":id,"content":"out"})];
    if let Some(text) = text {
        content.push(json!({"type":"text","text":text}));
    }
    json!({"role":"user","content":content})
}

fn answer() -> Value {
    json!({"role":"assistant","content":[
        {"type":"thinking","thinking":"done","signature":"sig"},
        {"type":"text","text":"finished"}]})
}

/// The planner's answer for a view that replaces the opening prompt, so every signed
/// thinking block after it sees its prefix change.
fn outcome(messages: &[Value], at_ceiling: bool) -> PlanOutcome {
    let sources: Vec<SourceMessage> = messages
        .iter()
        .enumerate()
        .map(|(n, m)| SourceMessage::native(n as u64, m.to_string().into_bytes(), vec![]))
        .collect();
    let frozen: Vec<Box<RawValue>> = sources
        .iter()
        .map(|s| serde_json::from_slice(&s.ingest).unwrap())
        .collect();
    let transcript = transcript(&sources).unwrap();
    let cache = std::sync::Mutex::default();
    let harness = NativeHarness {
        cache: &cache,
        sources: &sources,
        frozen: &frozen,
        body: BODY,
        extended_ttl: false,
        unwritten_prefix_binding: false,
    };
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
            ViewRange::replace(0, 1, r#"[{"role":"user","content":"summary"}]"#),
            ViewRange::keep(1, last.ordinal + 1),
        ],
    );
    build(PlanInput {
        transcript: &transcript,
        view: &view,
        previous: &Plan::default(),
        harness: &harness,
        signed_policy: signed_policy(BODY, at_ceiling),
    })
}

fn applied(outcome: &PlanOutcome) -> bool {
    matches!(
        outcome,
        PlanOutcome::Ready {
            companion: false,
            ..
        }
    )
}

#[test]
fn text_riding_with_tool_results_does_not_end_the_turn() {
    for text in [
        "A reminder the gateway steered into the turn.",
        "<system-reminder>The task list is empty.</system-reminder>",
    ] {
        let messages = [prompt("go"), call("a"), results("a", Some(text))];
        assert_eq!(outcome(&messages, false), PlanOutcome::Deferred, "{text}");
        let longer = [
            prompt("go"),
            call("a"),
            results("a", Some(text)),
            call("b"),
            results("b", None),
        ];
        assert_eq!(outcome(&longer, false), PlanOutcome::Deferred, "{text}");
    }
}

/// A new prompt ends the turn before it: the view applies at once, keeping the
/// completed thinking, which the binding model's drop-block control lets the server
/// drop if its prefix changed.
#[test]
fn a_new_prompt_applies_the_view_under_drop_block() {
    assert_eq!(
        signed_policy(BODY, false),
        SignedPolicy::KeepCompletedDeferCurrent { at_ceiling: false }
    );
    let messages = [
        prompt("go"),
        call("a"),
        results("a", Some("<system-reminder>note</system-reminder>")),
        answer(),
        prompt("next"),
    ];
    assert!(applied(&outcome(&messages, false)));
}

/// At the context ceiling the view applies inside the tool loop, as before.
#[test]
fn the_ceiling_applies_the_view_inside_a_tool_loop() {
    let messages = [
        prompt("go"),
        call("a"),
        results("a", Some("<system-reminder>note</system-reminder>")),
    ];
    assert!(applied(&outcome(&messages, true)));
}

/// Claude Code sends an interrupt (Esc) followed by a new prompt as one user message:
/// an error result for the interrupted call, then the prompt's text. No header or
/// body field marks the new prompt, and the text is never classified by wording, so
/// the message reads as continuing the interrupted turn: the view keeps waiting until
/// that turn ends.
#[test]
fn an_interrupt_followed_by_a_prompt_reads_as_the_same_turn() {
    let interrupted = json!({"role":"user","content":[
        {"type":"tool_result","tool_use_id":"a","is_error":true,
         "content":"The user doesn't want to proceed with this tool use."},
        {"type":"text","text":"[Request interrupted by user for tool use]"},
        {"type":"text","text":"Do something else instead."}]});
    let messages = [prompt("go"), call("a"), interrupted];
    assert_eq!(outcome(&messages, false), PlanOutcome::Deferred);
}
