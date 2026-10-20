//! Attach admission for the asynchronous Anthropic-message contract.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AttachCheck {
    Ok,
    Structural(String),
    Unreachable(String),
}

pub const LINKED_ROLE_PACKAGES: [(&str, &str); 3] = [
    ("compaction-provider", "0.3.1"),
    ("llm-runner", "0.3.2"),
    ("tool-provider", "0.7.2"),
];

pub fn classify_describe(bytes: &[u8]) -> AttachCheck {
    let value = match serde_json::from_slice::<serde_json::Value>(bytes) {
        Ok(value) => value,
        Err(error) => {
            return AttachCheck::Structural(format!("role.describe invalid JSON: {error}"))
        }
    };
    match crate::async_compaction::check_describe(&value) {
        Ok(()) => AttachCheck::Ok,
        Err(error) => AttachCheck::Structural(error.to_string()),
    }
}
#[cfg(all(feature = "replay-harness", not(debug_assertions)))]
compile_error!("replay-harness instrumentation must not ship in a release gateway");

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
    fn async_profile_admission_has_no_bundle_or_transform_role_requirement() {
        let value = serde_json::json!({"majors":[{"version":"compaction-provider/v1","ops":["role.describe","compaction.setup","view.get","compaction.ride"]}],"implementation_version":"mc-async","serializer_profiles":["anthropic-messages"],"runner_groups":["tags","transcript_reads"]});
        assert_eq!(
            classify_describe(&serde_json::to_vec(&value).unwrap()),
            AttachCheck::Ok
        );
        let mut missing = value;
        missing["serializer_profiles"] = serde_json::json!(["owned-broca"]);
        assert!(matches!(
            classify_describe(&serde_json::to_vec(&missing).unwrap()),
            AttachCheck::Structural(_)
        ));
    }
}
