//! What the shared runner contract offers and a harness here doesn't serve, with the reason.
//!
//! Every part of the contract beyond its required one is optional, so nothing fails when a
//! harness lacks one: a plan leaves it out, and a person finds it missing. This list makes
//! that visible. A contract version that adds a group or a hook fails the test until each
//! harness declares it or the list says why it doesn't, and so does a harness that has begun
//! to declare a listed one.
use super::*;
use cortexkit_role_llm_runner::capabilities;
use std::collections::BTreeSet;

/// The four harnesses by their first letters: OpenCode 2, Pi, Claude Code, Antigravity.
const HARNESSES: [(char, &str); 4] = [
    ('O', "opencode2"),
    ('P', "pi"),
    ('C', "claude-code"),
    ('A', "antigravity"),
];

const TO_BUILD: &str = "to be built";
const WITH_THE_HOST: &str =
    "declared for a session or by a setting, so the module's own answer doesn't have it";
const NOBODY_ASKS: &str = "nothing sends or reads it yet";

/// Groups that the module's own `role.describe` lacks for these harnesses.
const GROUPS_NOT_DECLARED: &[(&str, &str, &str)] = &[
    ("cache_policy", "OPCA", WITH_THE_HOST),
    ("cache_tool_waits", "OPCA", WITH_THE_HOST),
    ("fork_tools", "OPCA", WITH_THE_HOST),
    ("restart_survival", "OPCA", WITH_THE_HOST),
    ("sealed_history", "OPCA", WITH_THE_HOST),
    ("held_release", "OPCA", TO_BUILD),
    ("persistent_reasoning", "OPCA", TO_BUILD),
    ("temperature", "OPCA", TO_BUILD),
    ("attachments", "A", TO_BUILD),
    ("block_order", "A", TO_BUILD),
    ("call_yield", "A", TO_BUILD),
    ("fork_answer", "A", TO_BUILD),
    ("fork_effort", "A", TO_BUILD),
    ("max_output_tokens", "A", TO_BUILD),
    ("media_only_send", "PA", TO_BUILD),
    ("media_refs", "A", TO_BUILD),
    ("no_tools", "PA", TO_BUILD),
    ("notice_yield", "A", TO_BUILD),
    ("notices", "A", TO_BUILD),
    ("output_refs", "PCA", TO_BUILD),
    ("plan_notes", "A", TO_BUILD),
    ("session_retention", "P", TO_BUILD),
    ("tool_media_refs", "A", TO_BUILD),
    ("tool_versions", "A", TO_BUILD),
    ("turn_directives", "A", TO_BUILD),
    ("user_commands", "A", TO_BUILD),
    // Served in part. A declaration promises every rule of the group.
    (
        "held_calls",
        "OPCA",
        "answered, but not checked against the group's rules",
    ),
    (
        "run_awaits",
        "OPCA",
        "answered, but not checked against the group's rules",
    ),
    ("call_outcomes", "OPCA", NOBODY_ASKS),
    ("dispatch_attribution", "OPCA", NOBODY_ASKS),
    ("head_fallback", "OPCA", NOBODY_ASKS),
    ("input_token_cap", "OPCA", NOBODY_ASKS),
    ("run_cause", "OPCA", NOBODY_ASKS),
    ("step_liveness", "OPCA", NOBODY_ASKS),
    (
        "sender_attribution",
        "OPCA",
        "no plan asks for the header; needed before a chat bot may write to a session here",
    ),
    (
        "plan_facts",
        "OPCA",
        "a plan item that carries facts is sent without them",
    ),
    (
        "tool_upfront",
        "OPCA",
        "each harness decides by itself which tools it loads first",
    ),
    (
        "account_route",
        "OPCA",
        "AI Model Routing names the account itself",
    ),
    (
        "routed_accounts",
        "OPCA",
        "AI Model Routing chooses among all sign-ins",
    ),
    (
        "adopt_open",
        "OPCA",
        "a head is opened by harness.host_start",
    ),
    (
        "archive_prunes_reasoning",
        "OPCA",
        "each harness keeps its own store, and this runner doesn't rewrite it",
    ),
    (
        "call_input_receipt",
        "OPCA",
        "withdrawn before it was served: senders keep the check that they have",
    ),
    (
        "session_class",
        "OPCA",
        "a well-formed label is accepted and changes nothing",
    ),
    (
        "structured_output_per_session",
        "OPCA",
        "a harness here answers it for each run",
    ),
    (
        "history_intake",
        "PCA",
        "the others don't say that the first intake of a long history is still going",
    ),
    (
        "live_ids",
        "OCA",
        "these harnesses name a reply when it begins, so its words have one name from the start",
    ),
    (
        "refresh_relaunch",
        "CA",
        "a plan change reaches these agents without a new process, on Claude Code a run later",
    ),
    (
        "service_tier",
        "CA",
        "the sign-ins that these agents use here offer none",
    ),
];

/// Step hooks that no harness serves. `STEP_HOOKS` is one list for all of them.
const HOOKS_NOT_SERVED: &[(&str, &str)] = &[
    ("pre_tool", TO_BUILD),
    ("post_tool", TO_BUILD),
    (
        "post_assistant",
        "a harness writes its reply itself, before this runner could change it",
    ),
];

fn describe(harness: char) -> Value {
    match harness {
        'O' => describe_opencode2_with(false),
        'P' => describe_pi_with(false),
        'C' => describe_claude_code(),
        _ => serde_json::to_value(describe_antigravity_contract(true)).unwrap(),
    }
}

#[test]
fn each_part_of_the_contract_is_served_or_has_a_reason() {
    let known: BTreeSet<&str> = capabilities::GROUPS.iter().map(|(name, _)| *name).collect();
    let mut wrong = Vec::new();
    for (letter, harness) in HARNESSES {
        let description = describe(letter);
        let declared: BTreeSet<&str> = description["capabilities"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(Value::as_str)
            .collect();
        let listed: BTreeSet<&str> = GROUPS_NOT_DECLARED
            .iter()
            .filter(|(_, harnesses, _)| harnesses.contains(letter))
            .map(|(name, _, _)| *name)
            .collect();
        for name in &known {
            match (declared.contains(name), listed.contains(name)) {
                (false, false) => wrong.push(format!("{harness} lacks {name} without a reason")),
                (true, true) => wrong.push(format!("{harness} declares {name}: drop its reason")),
                _ => {}
            }
        }
        wrong.extend(
            listed
                .difference(&known)
                .map(|name| format!("the contract has no group {name}")),
        );
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

#[test]
fn each_step_hook_is_served_or_has_a_reason() {
    let served: BTreeSet<&str> = STEP_HOOKS.iter().copied().collect();
    let listed: BTreeSet<&str> = HOOKS_NOT_SERVED.iter().map(|(name, _)| *name).collect();
    assert!(served.is_disjoint(&listed), "{served:?} {listed:?}");
    let all: BTreeSet<&str> = served.union(&listed).copied().collect();
    let contract = cortexkit_role_step_transform_provider::subscription::Hook::ALL;
    let contract: BTreeSet<&str> = contract.iter().map(|hook| hook.as_str()).collect();
    assert_eq!(all, contract);
}
