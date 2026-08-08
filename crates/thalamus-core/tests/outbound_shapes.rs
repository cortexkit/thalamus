//! Provider-shape refusals, checked against bodies the provider itself ruled on.
//!
//! The outbound gate refuses request shapes the provider rejects. Most of those rules can
//! only be confirmed by asking the provider, so the fixtures here are trimmed extracts of
//! real request bodies whose verdicts were observed: one that drew a refusal and one that
//! was accepted, taken from the same conversation minutes apart.
//!
//! WHY THIS LIVES IN `tests/` RATHER THAN BESIDE THE CODE: a check whose whole purpose is
//! to prevent a shape from being sent can never be exercised in production once the
//! upstream cause is fixed, because the shape stops arising. Its evidence therefore has to
//! be reproduced on a schedule rather than observed, and only this directory is reached by
//! the workspace test filter. A version of this that runs when someone remembers to run it
//! proves the gate once and then quietly decays.
//!
//! WHAT WOULD MAKE THESE FIXTURES WRONG, since nothing here can detect it: they encode the
//! provider's refusal criteria as observed at one moment. If those criteria change, these
//! keep passing while describing a provider that no longer exists. The recorded verdicts
//! are noted in `fixtures/PROVENANCE.md` with what they were observed against, so a future
//! reader can tell a calibrated fixture from a stale one.

use thalamus_core::validate_anthropic_outbound;

fn fixture(name: &str) -> Vec<u8> {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures")
        .join(name);
    std::fs::read(&path).unwrap_or_else(|error| panic!("read {}: {error}", path.display()))
}

/// The shape the provider refused: two adjacent assistant messages that together carry two
/// reasoning blocks. It merges consecutive same-role messages into one turn, and rejects a
/// turn whose reasoning is not what it produced.
#[test]
fn refuses_the_body_the_provider_refused() {
    let error = validate_anthropic_outbound(&fixture("merged_reasoning_refused.json"))
        .expect_err("this body drew a refusal from the provider and must not be sent");
    assert!(
        error.contains("adjacent assistant messages"),
        "refused for the wrong reason: {error}"
    );
}

/// The neighbouring pass from the same conversation, which the provider accepted. Without
/// this the gate could satisfy the test above by refusing everything, and a gate that
/// refuses everything fails closed on every healthy request.
#[test]
fn accepts_the_body_the_provider_accepted() {
    validate_anthropic_outbound(&fixture("merged_reasoning_accepted.json"))
        .expect("this body was accepted by the provider and must still pass");
}

/// The two fixtures differ in the property under test rather than incidentally.
///
/// Both were trimmed from real bodies by hand, and a trim that accidentally removed the
/// distinguishing message would leave two tests that pass for reasons unrelated to the
/// rule. This asserts the refused one carries an assistant message whose only content is
/// reasoning and the accepted one does not, so the pair keeps discriminating even if
/// someone re-trims them.
#[test]
fn the_fixtures_differ_in_the_property_under_test() {
    fn lone_reasoning_messages(bytes: &[u8]) -> usize {
        let body: serde_json::Value = serde_json::from_slice(bytes).unwrap();
        body["messages"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|message| {
                message["role"] == "assistant"
                    && message["content"]
                        .as_array()
                        .is_some_and(|blocks| blocks.iter().all(|b| b["type"] == "thinking"))
            })
            .count()
    }
    assert_eq!(
        lone_reasoning_messages(&fixture("merged_reasoning_refused.json")),
        1,
        "the refused fixture no longer carries the shape it exists to demonstrate"
    );
    assert_eq!(
        lone_reasoning_messages(&fixture("merged_reasoning_accepted.json")),
        0,
        "the accepted fixture has acquired the shape it exists to contrast with"
    );
}
