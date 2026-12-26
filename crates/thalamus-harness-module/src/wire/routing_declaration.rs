//! What AI Model Routing reads about this runner in the module's manifest: which harnesses it can
//! choose the runner for, and what each of them can do.

use cortexkit_role_routing::placement::HarnessCapability;

/// What a harness can start when configured.
struct HarnessLimit {
    starts_sessions: bool,
}

const HARNESS_LIMITS: &[(&str, HarnessLimit)] = &[
    (
        crate::opencode2::HARNESS,
        HarnessLimit {
            starts_sessions: crate::opencode2::Opencode2Host::STARTS_SESSIONS,
        },
    ),
    (
        crate::pi_head::HARNESS,
        HarnessLimit {
            starts_sessions: crate::pi_head::PiHeadHost::STARTS_SESSIONS,
        },
    ),
    (
        crate::claude_code::HARNESS,
        HarnessLimit {
            starts_sessions: crate::claude_code::host::ClaudeCodeHost::STARTS_SESSIONS,
        },
    ),
    (
        crate::antigravity::HARNESS,
        HarnessLimit {
            starts_sessions: crate::antigravity::host::AntigravityHost::STARTS_SESSIONS,
        },
    ),
];

/// The harnesses routing may select this runner for: OpenCode 2, the default; Pi heads,
/// whose relay lives in the Pi extension; Claude Code and Antigravity, whose gateways ask
/// routing for each request's account. HELLO is sent before deployment settings are
/// available, so this lists everything the build can host, not just the configured hosts.
pub(super) const ROUTED_HARNESSES: &[&str] = &[
    crate::opencode2::HARNESS,
    crate::pi_head::HARNESS,
    crate::claude_code::HARNESS,
    crate::antigravity::HARNESS,
];

/// This runner's entry in the manifest's `role_declarations["routing/v1"]` slot, which
/// the routing provider reads from the daemon catalog. HELLO precedes configuration,
/// so the entry describes this build's harnesses, start support and task capabilities.
/// Routing asks `role.describe` separately for the providers and models each configured
/// harness currently serves.
pub(super) fn routing_declarations(
    harnesses: &[&str],
) -> std::collections::BTreeMap<String, serde_json::Map<String, serde_json::Value>> {
    let limits = HARNESS_LIMITS
        .iter()
        .filter(|(harness, _)| harnesses.contains(harness));
    let starts_sessions = limits.clone().any(|(_, limit)| limit.starts_sessions);
    let harness_limits: serde_json::Map<String, serde_json::Value> = limits
        .map(|(harness, limit)| {
            let groups = crate::runner::declared_host_groups(harness);
            let entry = serde_json::json!({
                "starts_sessions": limit.starts_sessions,
                "capabilities": routing_capabilities(&groups, limit.starts_sessions),
            });
            ((*harness).to_owned(), entry)
        })
        .collect();
    let slot = serde_json::json!({"runner": {
        "follows_account_choice": true,
        "starts_sessions": starts_sessions,
        "harnesses": harnesses,
        "default_harness": harnesses.first(),
    }});
    let serde_json::Value::Object(mut slot) = slot else {
        unreachable!("a JSON object literal")
    };
    if !harness_limits.is_empty() {
        slot["runner"]["harness_limits"] = serde_json::Value::Object(harness_limits);
    }
    std::collections::BTreeMap::from([(
        cortexkit_role_routing::ROLE_DECLARATIONS_KEY.to_owned(),
        slot,
    )])
}

pub(super) fn routing_capabilities(
    groups: &[&str],
    starts_sessions: bool,
) -> Vec<HarnessCapability> {
    use cortexkit_role_llm_runner::capabilities as runner;
    use HarnessCapability::*;

    let mut capabilities = Vec::new();
    if groups.contains(&runner::PLANS) {
        capabilities.push(Plans);
    }
    if groups.contains(&runner::FORK_ANSWER) {
        capabilities.push(ForkAnswer);
    }
    if groups.contains(&runner::STRUCTURED_OUTPUT) {
        capabilities.extend([SubmitTool, FinalText]);
    }
    if groups.contains(&runner::MAX_OUTPUT_TOKENS) {
        capabilities.push(OutputCap);
    }
    // Routing's one-off task needs a new tool-free session, not just a turn on a session
    // that has already attached to the runner.
    if starts_sessions && groups.contains(&runner::NO_TOOLS) {
        capabilities.push(OneOff);
    }
    capabilities
}
