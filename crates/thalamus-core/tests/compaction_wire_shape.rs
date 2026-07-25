//! Checks the compaction matcher against the request the harness really sends.
//!
//! The module's own tests are built from fixtures written by hand, so they only prove the
//! matcher agrees with what its author believed the request looks like. That belief was
//! wrong in a way that mattered: the instruction arrives as a later part of the final
//! message rather than the first, so a matcher written from a plain description of the
//! feature would have recognised nothing at all while appearing perfectly reasonable.
//!
//! The fixtures here are trimmed from a recorded exchange. Conversation content is
//! replaced with placeholders, since it is incidental, but the instruction text and the
//! arrangement of parts in the final message are kept exactly as they arrived. The pair is
//! a compaction request and an ordinary turn from the same conversation, one message
//! apart, which is the narrowest difference the matcher has to be able to tell apart.

use thalamus_core::compaction::is_compaction_request;

fn fixture(name: &str) -> serde_json::Value {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures")
        .join(name);
    let bytes = std::fs::read(&path).unwrap_or_else(|e| panic!("read {}: {e}", path.display()));
    serde_json::from_slice(&bytes).unwrap_or_else(|e| panic!("parse {}: {e}", path.display()))
}

#[test]
fn the_recorded_compaction_request_is_recognised() {
    assert!(
        is_compaction_request(&fixture("compaction_request.json")),
        "failed to recognise a compaction request recorded from the harness itself; \
         treating it as a turn reissues the last message's identity and builds the \
         summary from our projection instead of the harness's own history"
    );
}

#[test]
fn the_recorded_ordinary_turn_is_not_recognised() {
    assert!(
        !is_compaction_request(&fixture("ordinary_turn.json")),
        "treated an ordinary turn as a compaction request; this is the expensive \
         direction, because such a request would be answered with a summary nobody asked for"
    );
}

/// The two fixtures differ only in the final message gaining one part.
///
/// Asserted here so the pair cannot quietly drift into two unrelated requests, which
/// would leave both tests passing while no longer demonstrating that the matcher can
/// tell apart the two shapes it will actually meet.
#[test]
fn the_fixtures_differ_only_in_the_appended_instruction() {
    let parts = |name: &str| -> Vec<String> {
        fixture(name)["messages"]
            .as_array()
            .and_then(|messages| messages.last())
            .and_then(|last| last["content"].as_array())
            .map(|parts| {
                parts
                    .iter()
                    .map(|part| part["type"].as_str().unwrap_or("?").to_string())
                    .collect()
            })
            .unwrap_or_default()
    };

    let ordinary = parts("ordinary_turn.json");
    let compaction = parts("compaction_request.json");
    assert_eq!(
        ordinary,
        vec!["tool_result"],
        "the ordinary turn should end with just the tool result it was carrying"
    );
    assert_eq!(
        compaction,
        vec!["tool_result", "text"],
        "the instruction should be appended AFTER the existing content; if it ever \
         arrives first, a matcher that only inspects later parts would start missing it"
    );
}
