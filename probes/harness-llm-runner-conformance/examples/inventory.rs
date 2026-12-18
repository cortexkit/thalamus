//! Prints the published case catalogue; this is not a live conformance run.
use cortexkit_role_llm_runner_conformance::{Capability, CASES};
use std::collections::BTreeSet;

fn main() {
    let declared: BTreeSet<_> = thalamus_harness_module::runner::GROUPS
        .iter()
        .filter_map(|group| Capability::from_group(group))
        .chain([
            Capability::MaxSteps,
            Capability::MaxOutputTokens,
            Capability::NoTools,
        ])
        .collect();
    println!(
        "Published kit 0.19.44: {} cases. No live adapter was run.\n",
        CASES.len()
    );
    println!("| Case | Status | Adapter requirements / reason |");
    println!("|---|---|---|");
    for case in CASES {
        let missing: Vec<_> = case
            .requires
            .iter()
            .filter(|cap| cap.group().is_some() && !declared.contains(cap))
            .map(|cap| cap.name())
            .collect();
        let excludes = !case.requires_undeclared_any.is_empty()
            && case
                .requires_undeclared_any
                .iter()
                .all(|cap| declared.contains(cap));
        let any_missing = !case.requires_any.is_empty()
            && !case.requires_any.iter().any(|cap| declared.contains(cap));
        let (status, reason) = if !missing.is_empty() {
            (
                "not applicable",
                format!("Undeclared groups: {}", missing.join(", ")),
            )
        } else if excludes {
            (
                "not applicable",
                "Tests the absence of a group this runner declares".into(),
            )
        } else if any_missing {
            (
                "not applicable",
                "No alternative required group is declared".into(),
            )
        } else if case.name.starts_with("run_cancel_") {
            (
                "not applicable",
                "Requires step_boundary in run_cancel.at; this runner serves now only".into(),
            )
        } else if case.name == "run_context_ceiling_wait_is_not_a_stall" {
            (
                "not applicable",
                "Ceiling waiting is served with views wiring; HoldContextCeiling is unavailable"
                    .into(),
            )
        } else if case.name == "guaranteed_steer_never_pending_or_unknown" {
            (
                "not applicable",
                "This runner advertises confirm receipts, not guaranteed".into(),
            )
        } else {
            let hooks: Vec<_> = case
                .requires
                .iter()
                .filter(|cap| cap.group().is_none())
                .map(|cap| cap.name())
                .collect();
            let mut reason = "Real daemon route, scripted model/tool provider".to_owned();
            if !hooks.is_empty() {
                reason.push_str(&format!("; {}", hooks.join(", ")));
            }
            if case.name.starts_with("adopt_") {
                reason.push_str("; host_plan/start_host_session");
            }
            if case.name.starts_with("delivery_order_") {
                reason
                    .push_str("; plan_sender/send_fields_with_plan, native boundary observations");
            }
            if case.name.starts_with("retention_") || case.name == "crash_at_RetentionTombstoned" {
                reason.push_str(
                    "; deletion-store inspection, expiry clock or real wait, export classification",
                );
            }
            ("unverified", reason)
        };
        println!("| `{}` | {} | {} |", case.name, status, reason);
    }
}
