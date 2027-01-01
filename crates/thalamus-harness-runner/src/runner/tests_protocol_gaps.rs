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
    ("sealed_first", "OPCA", WITH_THE_HOST),
    (
        "kept_items",
        "OPCA",
        "a plan marks an item optional only for a runner that takes `fetch-plan-optional-tools/v1`; \
         here a refresh without a provider's answer is refused and the plan in force stays",
    ),
    // OpenCode 2 declares it by itself from 2.6.0 on.
    ("persistent_reasoning", "O", WITH_THE_HOST),
    (
        "persistent_reasoning",
        "P",
        "Pi drops the model's timing items from its history, and the next request needs them",
    ),
    (
        "persistent_reasoning",
        "CA",
        "only OpenAI's models have the mode, and these agents run none of them",
    ),
    (
        "fork_effort",
        "A",
        "Google serves each effort of a model as a model of its own, so a question at another \
         effort would miss the chat's cached prefix, which the group must keep",
    ),
    (
        capabilities::BILLING_OWNER,
        "OPCA",
        "linked sessions need a verified parent before a saved account or approval can be used",
    ),
    (
        capabilities::CARD_WITHDRAWAL,
        "OPCA",
        "not declared until all hosts pass; OpenCode 2 does not reliably withdraw the recorded card on interrupt",
    ),
    (
        capabilities::DECISION_ACCOUNTS_ONLY,
        "OP",
        "the host's sign-in plugin can send on its own login without a routing answer",
    ),
    (
        "adopt_import",
        "OPCA",
        "harness.host_start gives an imported chat its plan at the end of the import",
    ),
    ("call_outcomes", "OPCA", NOBODY_ASKS),
    ("dispatch_attribution", "OPCA", NOBODY_ASKS),
    ("head_fallback", "OPCA", NOBODY_ASKS),
    ("input_token_cap", "OPCA", NOBODY_ASKS),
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
        "kept_parts",
        "OPCA",
        "the operations for a chat's kept earlier parts aren't built yet",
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
const HOOKS_NOT_SERVED: &[(&str, &str)] = &[(
    "post_assistant",
    "a harness writes its reply itself, before this runner could change it",
)];

#[tokio::test]
async fn each_part_of_the_contract_is_served_or_has_a_reason() {
    let known: BTreeSet<&str> = capabilities::GROUPS.iter().map(|(name, _)| *name).collect();
    let mut wrong = Vec::new();
    for (letter, harness) in HARNESSES {
        let fixture = stand_in::fixture_for(harness);
        let runner = &fixture.runner;
        runner.set_plan_waits(true);
        runner.set_mid_run_model(true);
        runner.set_selected_turn(true);
        runner.set_other_key_at_limit(true);
        runner.set_session_holds(true);
        runner.set_spend_limit_refusals(true);
        runner.set_turn_end_stamps(true);
        runner.set_follows_folder(true);
        runner.set_spend_check_waits(true);
        runner.set_spending_unsettled(true);
        let mut binding = stand_in::owner();
        binding.identity = subc_protocol::BindIdentity::new(harness, "s1");
        let description = fixture
            .call(&binding, "role.describe", json!({}))
            .await
            .unwrap();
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
