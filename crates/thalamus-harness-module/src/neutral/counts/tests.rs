use cortexkit_role_compaction::part::{body_digest, Delivered, PartBody};
use cortexkit_role_compaction::read::{entry_digest, Entry};
use cortexkit_role_compaction::setup::ModelRef;
use cortexkit_role_compaction::tokens::{PartTokens, ReasoningTokens};
use serde_json::{json, Value};

use super::{carries_counts, strip_counts, Cache, TokenFamily};
use crate::neutral::{compact, number, opencode2, Known};

fn model() -> ModelRef {
    ModelRef::new("anthropic", "claude-opus-5-5")
}

fn count(text: &str) -> u64 {
    TokenFamily::for_model(&model()).count(text).unwrap()
}

/// A user turn and the assistant step answering it, as OpenCode 2 stores them: the step
/// thought (signed, as Anthropic's thinking is), said something and ran a tool, with
/// `tokens` its stored usage. A send rode the tool's result.
fn session(tokens: Value) -> Vec<Entry> {
    let rows = [
        json!({"id": "u1", "type": "user", "time": {"created": 1}, "text": "List the files."}),
        json!({"id": "a1", "type": "assistant", "time": {"created": 2}, "tokens": tokens,
               "content": [
                   {"type": "reasoning", "text": "The user wants a listing.",
                    "native": {"signature": "sig"}},
                   {"type": "text", "text": "Listing them now."},
                   {"type": "tool", "id": "c1", "name": "bash",
                    "state": {"status": "completed", "input": {"command": "ls"},
                              "content": [{"type": "text", "text": "a.txt\nb.txt"}]}},
                   {"type": "tool", "id": "c2", "name": "bash",
                    "state": {"status": "running", "input": {"command": "pwd"}}}]}),
    ];
    let mut known = Known::default();
    known.delivered.insert(
        "a1/c1".into(),
        vec![Delivered::new("prefrontal-core", "Ride text.")],
    );
    let mut entries = opencode2::entries(&rows, 1, &known).unwrap();
    number(0, &mut entries);
    entries
}

/// `entry` with its counts, in full form.
fn counted(entry: &Entry) -> Entry {
    let cache = Cache::default();
    let mut formed = entry.clone();
    cache.counting(&model()).add(entry, &mut formed);
    formed
}

/// What the step generated besides its reasoning, counted by hand: its text after the
/// tag prefix the runner renders it with, and each call's name and arguments.
fn visible() -> u64 {
    count("§2§ Listing them now.")
        + count("bash")
        + count(r#"{"command":"ls"}"#)
        + count("bash")
        + count(r#"{"command":"pwd"}"#)
}

/// On Anthropic routes the provider reports thinking only inside the output tokens, and
/// OpenCode 2 stores `reasoning: 0`. The estimate is then the output less everything
/// else the step generated, not zero and not missing.
#[test]
fn reasoning_reported_as_zero_is_the_output_less_what_else_the_step_generated() {
    let entries = session(json!({"input": 40, "output": 900, "reasoning": 0,
                                 "cache": {"read": 0, "write": 0}}));
    let step = counted(&entries[1]);
    assert!(visible() > 0 && visible() < 900);
    assert_eq!(
        step.reasoning_tokens,
        Some(ReasoningTokens::new(900 - visible(), false))
    );
}

/// A provider that reports reasoning on its own (OpenAI, Gemini) gives the count.
#[test]
fn reasoning_reported_on_its_own_is_the_count() {
    let entries = session(json!({"input": 40, "output": 300, "reasoning": 600,
                                 "cache": {"read": 0, "write": 0}}));
    assert_eq!(
        counted(&entries[1]).reasoning_tokens,
        Some(ReasoningTokens::new(600, false))
    );
}

/// Without an output count there is nothing to estimate from: the field is left out,
/// which the provider reads as unknown, never as zero.
#[test]
fn reasoning_without_an_output_count_is_left_out() {
    for tokens in [
        json!({"input": 40, "output": 0, "reasoning": 0, "cache": {"read": 0, "write": 0}}),
        json!(null),
    ] {
        let entries = session(tokens.clone());
        let step = counted(&entries[1]);
        assert_eq!(step.reasoning_tokens, None, "{tokens}");
        assert!(carries_counts(&step), "the parts are still counted");
    }
}

/// A step that kept no reasoning has none to weigh, whatever its usage says.
#[test]
fn a_step_without_reasoning_gets_no_reasoning_count() {
    let mut entries = session(json!({"input": 40, "output": 900, "reasoning": 0}));
    entries[1]
        .parts
        .retain(|part| !matches!(part.body, PartBody::Reasoning { .. }));
    assert_eq!(counted(&entries[1]).reasoning_tokens, None);
}

/// Text parts count with their tag prefix; a finished tool counts its call and its
/// result with the prefix and the ride; reasoning and a running tool have no count.
#[test]
fn parts_count_their_content_as_rendered() {
    let entries = session(json!({"input": 40, "output": 900}));
    let user = counted(&entries[0]);
    assert_eq!(
        user.parts[0].tokens,
        Some(PartTokens::count(count("§1§ List the files.")))
    );
    let step = counted(&entries[1]);
    let tokens: Vec<Option<PartTokens>> = step.parts.iter().map(|part| part.tokens).collect();
    assert_eq!(
        tokens,
        [
            None,
            Some(PartTokens::count(count("§2§ Listing them now."))),
            Some(PartTokens::tool(
                count("bash") + count(r#"{"command":"ls"}"#),
                count("§3§ a.txt\nb.txt") + count("Ride text."),
            )),
            None,
        ]
    );
    match &step.parts[2].body {
        PartBody::Tool(tool) => assert_eq!(
            tool.delivered().unwrap()[0]
                .tokens
                .map(|tokens| tokens.count),
            Some(count("Ride text."))
        ),
        other => panic!("{other:?}"),
    }
}

/// Counts are metadata outside every checksum (W7): an entry and each of its parts keep
/// the checksum they had without counts, in full and in compact form.
#[test]
fn counts_leave_every_checksum_unchanged() {
    for entry in session(json!({"input": 40, "output": 900})) {
        let with_counts = counted(&entry);
        assert!(carries_counts(&with_counts));
        assert_eq!(with_counts.digest, entry.digest);
        assert_eq!(
            entry_digest(
                with_counts.role.clone(),
                with_counts.notice.as_ref(),
                &with_counts.parts
            ),
            entry.digest
        );
        for (part, plain) in with_counts.parts.iter().zip(&entry.parts) {
            assert_eq!(body_digest(part.seal.clone(), &part.body), plain.digest);
            assert_eq!(part.digest, plain.digest);
        }
        let mut compact_counted = compact(&entry);
        Cache::default()
            .counting(&model())
            .add(&entry, &mut compact_counted);
        assert_eq!(compact_counted.digest, compact(&entry).digest);
    }
}

#[test]
fn stripped_counts_leave_the_entry_as_it_was() {
    for entry in session(json!({"input": 40, "output": 900})) {
        let mut stripped = counted(&entry);
        strip_counts(&mut stripped);
        assert!(!carries_counts(&stripped));
        assert_eq!(stripped, entry);
    }
}

/// A model the name rules don't know is counted with a stand-in, said so.
#[test]
fn the_family_names_its_counting_rules_and_whether_they_are_the_models_own() {
    let claude = TokenFamily::for_model(&model());
    assert_eq!((claude.label.as_str(), claude.exact), ("claude-v5/1", true));
    let unknown = TokenFamily::for_model(&ModelRef::new("probe", "probe"));
    assert_eq!((unknown.label.as_str(), unknown.exact), ("o200k/1", false));
}
