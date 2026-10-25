//! Broca's `role.describe`, recorded through its real serve path before and after
//! 0.3.261 adds the `host_history`, `history_display` and `output_refs` groups and
//! their operations. Both ways Thalamus decodes it must still accept it and still
//! find `head_sender`, because that group is what makes a head without `sender` mean
//! "the app may not send" rather than "unknown".

use super::*;
use std::path::{Path, PathBuf};

const SAMPLES: &str = "tests/data/broca-describe-0.3.261";
const FILES: &[&str] = &[
    "role_describe.after.json",
    "role_describe.before.json",
    "role_describe_reader.after.json",
    "role_describe_reader.before.json",
];

fn root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join(SAMPLES)
}

fn sample(name: &str) -> Value {
    serde_json::from_slice(&std::fs::read(root().join(name)).unwrap()).unwrap()
}

#[test]
fn broca_describe_samples_keep_their_checksums() {
    let sums = std::fs::read_to_string(root().join("SHA256SUMS")).unwrap();
    let mut listed = Vec::new();
    for line in sums.lines() {
        let (expected, name) = line.split_once("  ").unwrap();
        let bytes = std::fs::read(root().join(name)).unwrap();
        assert_eq!(format!("{:x}", Sha256::digest(bytes)), expected, "{name}");
        listed.push(name.to_string());
    }
    listed.sort_unstable();
    assert_eq!(listed, FILES, "every sample has one checksum");
}

#[test]
fn every_broca_describe_decodes_on_both_paths_and_still_declares_head_sender() {
    // A head with no `sender`, as the send path reads it.
    let head: cortexkit_role_llm_runner::read::HeadMeta = serde_json::from_value(json!({
        "lineage_id": "l1", "first_ordinal": 0, "history_version": 1, "updated_at": 1,
        "last_run_state": {"run_id": "r1", "state": "active"},
    }))
    .unwrap();
    for name in FILES {
        let value = sample(name);
        // The reader caches only an answer that passes the contract's own check.
        let checked = check_describe(&value)
            .unwrap_or_else(|error| panic!("{name}: check_describe refused: {error:?}"));
        // The app send decodes it without the check.
        let decoded: RoleDescribe = serde_json::from_value(value)
            .unwrap_or_else(|error| panic!("{name}: plain decode refused: {error}"));
        for describe in [&checked, &decoded] {
            assert_eq!(
                send_grant(&head, Some(describe), false),
                SendGrant::MayNotSend,
                "{name}: a head without sender must read as no grant, not unknown"
            );
        }
    }
}
