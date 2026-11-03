//! Broca declaring `service_tier` (llm-runner) read through every Thalamus path that
//! decodes the surfaces it changes (`service-tier-1101`).
//!
//! The samples under `thalamus-app-reader/tests/fixtures/broca/service-tier-1101/` are
//! Broca's serve-path replies with service tiers switched on: `role.describe` declaring
//! the group, `run.status` and `run.result` whose usage gains the applied and served
//! tier, and the refusal of an unknown tier. Thalamus decodes the describe here; Stop
//! reads `run.status` and the app send maps the refusal, both tested beside them in
//! `send/tests.rs`. Thalamus never calls `run.result` on Broca, and the compaction ride
//! and the provider request are Magic Context's and OpenAI's to read, so those files are
//! checked only for their checksums.

use super::*;
use sha2::{Digest, Sha256};

const FIXTURES: &str = "../thalamus-app-reader/tests/fixtures/broca/service-tier-1101";

fn path(name: &str) -> std::path::PathBuf {
    std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join(FIXTURES)
        .join(name)
}

/// Every file SHA256SUMS lists is present and verifies.
#[test]
fn the_service_tier_samples_are_complete_and_their_checksums_verify() {
    let sums = std::fs::read_to_string(path("SHA256SUMS")).unwrap();
    let mut count = 0;
    for line in sums.lines() {
        let (digest, name) = line.split_once("  ").unwrap();
        let bytes = std::fs::read(path(name)).unwrap();
        assert_eq!(format!("{:x}", Sha256::digest(&bytes)), digest, "{name}");
        count += 1;
    }
    assert_eq!(count, 10);
}

/// Both describe decoders accept the declaration and see the group.
#[test]
fn both_describe_decoders_accept_service_tier() {
    let value: Value =
        serde_json::from_slice(&std::fs::read(path("role.describe.json")).unwrap()).unwrap();
    let value = value["result"].clone();
    let checked =
        crate::app_reader::broca::checked_describe(&value).unwrap_or_else(|| panic!("checked"));
    let plain: RoleDescribe =
        serde_json::from_value(value).unwrap_or_else(|error| panic!("plain: {error}"));
    for describe in [&checked, &plain] {
        assert!(describe.capabilities.iter().any(|g| g == "service_tier"));
    }
}
