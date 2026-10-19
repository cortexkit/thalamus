//! Attach-time compatibility belt.
//!
//! At attach the module reads magic-context's `status` op and checks the render-format
//! epochs it reports against this build's co-owned pins ([`PROFILE_EPOCH`],
//! [`EXPECTED_TAGGER_EPOCH`], [`MEMORY_RENDER_EPOCH`], [`COMPARTMENT_RENDER_EPOCH`]). The action splits by failure class
//! (the split is the load-bearing design decision — see the epoch-contract memo):
//!
//!   - STRUCTURAL incompatibility — the status op is unreadable, or a required epoch
//!     field is ABSENT or unparseable — means the two binaries cannot even agree on the
//!     format vocabulary. The transform is DISABLED so it can never mis-render a fold.
//!     A configured gateway refuses subsequent managed turns rather than forwarding
//!     the harness's raw history. Fail-closed.
//!   - Pure VALUE skew — every field present and parseable, but a value differs from
//!     the pin — is OBSERVED loudly (returned for the decision log + status surface)
//!     but does NOT disable. magic-context self-coordinates a content-only fold for
//!     every epoch bump (the epoch is folded into its own effective render_config), so
//!     the served bytes stay correct; a skew only means this build's expectations went
//!     stale and a rebuild is due. Disabling here would trade a cache-correct state for
//!     no transform at all — strictly worse.
//!
//! The `validate_rewritten` fence remains the correctness backstop under all of it: the
//! worst case of any skew is a raw forward, never a corrupt one.

use serde::Deserialize;

/// Compatibility pins checked against Magic Context's `status` response at attach.
/// A STRUCTURAL problem (a field absent or unparseable) means the binaries cannot agree
/// on the format, so the lane is not installed and turns are refused; a pure VALUE
/// difference is logged loudly but does not disable, because Magic Context
/// self-coordinates content-only recomposition for every version bump. Change these
/// only in a deploy coordinated with Magic Context.
///
/// `PROFILE_EPOCH` is the message-composition format version.
pub const PROFILE_EPOCH: u32 = 3;
/// The tagger feature-set epoch Magic Context must report (a value skew is logged).
pub const EXPECTED_TAGGER_EPOCH: u32 = 4;
/// The m0 memory-block render format version.
pub const MEMORY_RENDER_EPOCH: u32 = 3;
/// The m0/m1 compartment render format version.
pub const COMPARTMENT_RENDER_EPOCH: u32 = 2;

/// The epochs magic-context reports on its `status` op. All four are required; a
/// missing field deserializes to `None` and is treated as a STRUCTURAL problem.
#[derive(Debug, Clone, Deserialize)]
struct ReportedEpochs {
    profile_epoch: Option<u32>,
    tagger_epoch: Option<u32>,
    memory_render_epoch: Option<u32>,
    compartment_render_epoch: Option<u32>,
}

/// The status response shape (only the `epochs` map is consumed here).
#[derive(Debug, Clone, Deserialize)]
struct StatusResponse {
    epochs: Option<ReportedEpochs>,
}

/// The outcome of the attach-time epoch check.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AttachCheck {
    /// Every epoch present and equal to its pin — proceed normally.
    Ok,
    /// A pure value skew: all fields present + parseable, but at least one differs.
    /// Surfaced loudly; the transform stays ENABLED (magic-context self-folds the
    /// content transition). Carries a human-readable summary of the diffs.
    ValueSkew(String),
    /// magic-context ANSWERED the status op but with a format this build cannot reason
    /// about — the response is unparseable, or a required epoch field is absent /
    /// unparseable. The two binaries disagree on the vocabulary → disable the transform
    /// (subsequent managed turns are refused). Carries the reason.
    Structural(String),
    /// The status op could not be READ at all (magic-context not up yet / transport
    /// down). This is the NORMAL boot condition under lazy route binding + supervision
    /// start-order skew, NOT an incompatibility — so PROCEED (install the transform),
    /// logged and rechecked in the background until the first answer. An unreachable
    /// magic-context makes required transform calls refuse turns; a later structural
    /// answer disables the pipeline. Carries the reason. Never disables by itself.
    Unreachable(String),
}

/// Classify a `status` response against this build's epoch pins. Pure over the raw
/// response bytes so it is fully unit-testable without a live route.
pub fn classify_status(resp: &[u8]) -> AttachCheck {
    let parsed: StatusResponse = match serde_json::from_slice(resp) {
        Ok(p) => p,
        Err(e) => return AttachCheck::Structural(format!("status response unparseable: {e}")),
    };
    let Some(epochs) = parsed.epochs else {
        return AttachCheck::Structural("status response has no `epochs` field".to_string());
    };
    // Any absent required field is structural (the binaries disagree on the vocabulary).
    let (profile, tagger, memory, compartment) = match (
        epochs.profile_epoch,
        epochs.tagger_epoch,
        epochs.memory_render_epoch,
        epochs.compartment_render_epoch,
    ) {
        (Some(p), Some(t), Some(m), Some(c)) => (p, t, m, c),
        _ => {
            return AttachCheck::Structural(format!(
                "status epochs incomplete: profile={:?} tagger={:?} memory_render={:?} compartment_render={:?}",
                epochs.profile_epoch,
                epochs.tagger_epoch,
                epochs.memory_render_epoch,
                epochs.compartment_render_epoch
            ))
        }
    };
    // All present + parseable: a value difference is a pure skew (observe, do not
    // disable), because magic-context self-coordinates the content fold for the bump.
    let mut diffs = Vec::new();
    if profile != PROFILE_EPOCH {
        diffs.push(format!(
            "profile_epoch mine={PROFILE_EPOCH} theirs={profile}"
        ));
    }
    if tagger != EXPECTED_TAGGER_EPOCH {
        diffs.push(format!(
            "tagger_epoch mine={EXPECTED_TAGGER_EPOCH} theirs={tagger}"
        ));
    }
    if memory != MEMORY_RENDER_EPOCH {
        diffs.push(format!(
            "memory_render_epoch mine={MEMORY_RENDER_EPOCH} theirs={memory}"
        ));
    }
    if compartment != COMPARTMENT_RENDER_EPOCH {
        diffs.push(format!(
            "compartment_render_epoch mine={COMPARTMENT_RENDER_EPOCH} theirs={compartment}"
        ));
    }
    if diffs.is_empty() {
        AttachCheck::Ok
    } else {
        AttachCheck::ValueSkew(diffs.join("; "))
    }
}

/// The provider-role crate versions this build links, keyed as in a Claude Code
/// bundle's `package_versions`. A bundle naming any other version describes code
/// this gateway was not built against, so attachment refuses it. A test checks
/// these against `Cargo.lock`, so bumping a role crate without updating them fails.
pub const LINKED_ROLE_PACKAGES: [(&str, &str); 2] = [
    ("step-transform-provider", "0.2.1"),
    ("compaction-provider", "0.2.2"),
];

/// Check both advertised role descriptions against the expected Claude Code
/// capabilities. Every selected epoch, generation and policy must agree;
/// changing any selected value requires declaring a new attachment.
pub fn freeze_step_bundle(
    transform: &cortexkit_role_step_transform_provider::describe::RoleDescribe,
    compaction: &cortexkit_role_compaction_provider::describe::RoleDescribe,
    expected: &cortexkit_role_step_transform_provider::claude_code::ClaudeCodeCapabilities,
) -> Result<cortexkit_role_step_transform_provider::claude_code::ClaudeCodeCapabilities, String> {
    cortexkit_role_step_transform_provider::describe::check_describe(
        &serde_json::to_value(transform).map_err(|e| e.to_string())?,
    )
    .map_err(|errors| {
        errors
            .iter()
            .map(|e| e.name())
            .collect::<Vec<_>>()
            .join(", ")
    })?;
    cortexkit_role_compaction_provider::describe::check_describe(
        &serde_json::to_value(compaction).map_err(|e| e.to_string())?,
    )
    .map_err(|errors| {
        errors
            .iter()
            .map(|e| e.name())
            .collect::<Vec<_>>()
            .join(", ")
    })?;
    expected
        .validate()
        .map_err(|error| error.field.to_string())?;
    for (role, version) in LINKED_ROLE_PACKAGES {
        if expected.wire_majors.get(role).map(String::as_str) != Some("v1")
            || expected.package_versions.get(role).map(String::as_str) != Some(version)
        {
            return Err(format!("claude_code: unsupported {role} wire/package pin"));
        }
    }
    // Debug replay can use the configured Claude Code bundle when both provider
    // roles omit theirs. Advertised mismatches still refuse; release builds cannot
    // compile this feature because unadvertised capabilities are not trustworthy.
    #[cfg(feature = "replay-harness")]
    if transform.claude_code.is_none() && compaction.claude_code.is_none() {
        tracing::warn!(
            "REPLAY ONLY: MC advertises no Claude Code bundle; using the configured bundle"
        );
        return Ok(expected.clone());
    }
    if transform.claude_code.as_ref() != Some(expected)
        || compaction.claude_code.as_ref() != Some(expected)
    {
        return Err("claude_code: missing or unsupported frozen bundle pin".into());
    }
    Ok(expected.clone())
}

#[cfg(all(feature = "replay-harness", not(debug_assertions)))]
compile_error!("replay-harness is debug-only and must never be built for release");

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn linked_role_packages_match_the_lockfile() {
        // The versions this crate declares to Magic Context must be the ones it links.
        // Other workspace crates can lock a newer version of the same contract crate,
        // so read this crate's own dependency edge rather than every locked version.
        // Cargo.lock lists each package as a `[[package]]` table. A `dependencies`
        // entry is the bare name when one version is locked, and "name version" when
        // several are.
        let lock = include_str!("../../../Cargo.lock");
        let packages: Vec<&str> = lock.split("[[package]]").collect();
        let ours = packages
            .iter()
            .find(|entry| {
                entry
                    .lines()
                    .any(|line| line == "name = \"thalamus-module\"")
            })
            .expect("thalamus-module is in Cargo.lock");
        for (role, version) in LINKED_ROLE_PACKAGES {
            let name = format!("cortexkit-role-{role}");
            let edge = ours
                .lines()
                .map(|line| line.trim().trim_end_matches(',').trim_matches('"'))
                .find_map(|dep| match dep.split_once(' ') {
                    Some((dep_name, dep_version)) if dep_name == name => Some(dep_version),
                    None if dep == name => Some(""),
                    _ => None,
                })
                .unwrap_or_else(|| panic!("thalamus-module does not depend on {name}"));
            let linked = if edge.is_empty() {
                let name_line = format!("name = \"{name}\"");
                let locked: Vec<&str> = packages
                    .iter()
                    .filter(|entry| entry.lines().any(|line| line == name_line))
                    .filter_map(|entry| {
                        entry
                            .lines()
                            .find_map(|line| line.strip_prefix("version = \""))
                            .and_then(|rest| rest.strip_suffix('"'))
                    })
                    .collect();
                assert_eq!(
                    locked.len(),
                    1,
                    "{name}: a bare edge, but {locked:?} are locked"
                );
                locked[0]
            } else {
                edge
            };
            assert_eq!(linked, version, "{name} as linked by thalamus-module");
        }
    }

    #[test]
    fn unadvertised_step_bundle_refuses_without_replay_feature() {
        let transform: serde_json::Value =
            serde_json::from_str(include_str!("step_contract/vectors/transform.json")).unwrap();
        let mut compaction = transform["describe_base"].clone();
        compaction["majors"][0]["version"] = "compaction-provider/v1".into();
        compaction["majors"][0]["ops"] = serde_json::json!([
            "role.describe",
            "compaction.setup",
            "compaction.step",
            "compaction.view.read"
        ]);
        let expected = serde_json::from_value(transform["bundle"].clone()).unwrap();
        let transform = serde_json::from_value(transform["describe_base"].clone()).unwrap();
        let compaction = serde_json::from_value(compaction).unwrap();
        let result = freeze_step_bundle(&transform, &compaction, &expected);
        if cfg!(feature = "replay-harness") {
            assert_eq!(result.unwrap(), expected);
        } else {
            assert!(result
                .unwrap_err()
                .contains("missing or unsupported frozen bundle"));
        }
    }

    // Build a status body with explicit epoch values.
    fn body(profile: &str, tagger: &str, memory: &str, compartment: &str) -> Vec<u8> {
        format!(
            r#"{{"epochs":{{"profile_epoch":{profile},"tagger_epoch":{tagger},"memory_render_epoch":{memory},"compartment_render_epoch":{compartment}}}}}"#
        )
        .into_bytes()
    }

    #[test]
    fn all_epochs_matching_is_ok() {
        // If a pin bumps, this test moves with it. The co-owned constants are the test basis.
        let resp = body(
            &PROFILE_EPOCH.to_string(),
            &EXPECTED_TAGGER_EPOCH.to_string(),
            &MEMORY_RENDER_EPOCH.to_string(),
            &COMPARTMENT_RENDER_EPOCH.to_string(),
        );
        assert_eq!(classify_status(&resp), AttachCheck::Ok);
    }

    #[test]
    fn value_skew_is_observed_not_disabled() {
        // A profile_epoch one ahead of the pin: value skew, transform stays enabled.
        let resp = body(
            &(PROFILE_EPOCH + 1).to_string(),
            &EXPECTED_TAGGER_EPOCH.to_string(),
            &MEMORY_RENDER_EPOCH.to_string(),
            &COMPARTMENT_RENDER_EPOCH.to_string(),
        );
        match classify_status(&resp) {
            AttachCheck::ValueSkew(msg) => assert!(msg.contains("profile_epoch")),
            other => panic!("expected ValueSkew, got {other:?}"),
        }
    }

    #[test]
    fn memory_render_skew_is_observed() {
        let resp = body(
            &PROFILE_EPOCH.to_string(),
            &EXPECTED_TAGGER_EPOCH.to_string(),
            &(MEMORY_RENDER_EPOCH + 5).to_string(),
            &COMPARTMENT_RENDER_EPOCH.to_string(),
        );
        match classify_status(&resp) {
            AttachCheck::ValueSkew(msg) => assert!(msg.contains("memory_render_epoch")),
            other => panic!("expected ValueSkew, got {other:?}"),
        }
    }

    #[test]
    fn compartment_render_skew_is_observed() {
        let resp = body(
            &PROFILE_EPOCH.to_string(),
            &EXPECTED_TAGGER_EPOCH.to_string(),
            &MEMORY_RENDER_EPOCH.to_string(),
            &(COMPARTMENT_RENDER_EPOCH + 1).to_string(),
        );
        match classify_status(&resp) {
            AttachCheck::ValueSkew(msg) => assert!(msg.contains("compartment_render_epoch")),
            other => panic!("expected ValueSkew, got {other:?}"),
        }
    }

    #[test]
    fn absent_required_field_is_structural() {
        let resp = format!(
            r#"{{"epochs":{{"profile_epoch":{PROFILE_EPOCH},"tagger_epoch":{EXPECTED_TAGGER_EPOCH},"memory_render_epoch":{MEMORY_RENDER_EPOCH}}}}}"#
        );
        match classify_status(resp.as_bytes()) {
            AttachCheck::Structural(msg) => assert!(msg.contains("incomplete")),
            other => panic!("expected Structural, got {other:?}"),
        }
    }

    #[test]
    fn absent_epochs_map_is_structural() {
        let resp = br#"{"something_else":true}"#;
        match classify_status(resp) {
            AttachCheck::Structural(msg) => assert!(msg.contains("no `epochs`")),
            other => panic!("expected Structural, got {other:?}"),
        }
    }

    #[test]
    fn unparseable_status_is_structural() {
        match classify_status(br#"not json"#) {
            AttachCheck::Structural(msg) => assert!(msg.contains("unparseable")),
            other => panic!("expected Structural, got {other:?}"),
        }
    }

    #[test]
    fn unparseable_epoch_type_is_structural() {
        // A string where a u32 is required → serde fails the field → structural.
        let resp =
            br#"{"epochs":{"profile_epoch":"one","tagger_epoch":0,"memory_render_epoch":1}}"#;
        match classify_status(resp) {
            AttachCheck::Structural(msg) => assert!(msg.contains("unparseable")),
            other => panic!("expected Structural, got {other:?}"),
        }
    }
}
