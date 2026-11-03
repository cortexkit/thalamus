//! Broca advertising the `turn_system` delivery mode (llm-runner) read through every
//! Thalamus path that decodes the replies it changes (`turn-system-1101`).
//!
//! The samples under `thalamus-app-reader/tests/fixtures/broca/turn-system-1101/` are
//! Broca's serve-path replies before and after its turn-scoped system message writer:
//! `role.describe` lists one more value in `delivery_order_modes`, and every
//! `session.head` that grants a sender lists it in `sender.modes`. Thalamus decodes both
//! describe shapes, the head the reader and the app send read, the send grant the
//! reader derives from it, and the send reply the app send reads.

use super::*;
use sha2::{Digest, Sha256};

const FIXTURES: &str = "../thalamus-app-reader/tests/fixtures/broca/turn-system-1101";

fn path(name: &str) -> std::path::PathBuf {
    std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join(FIXTURES)
        .join(name)
}

fn result(side: &str, name: &str) -> Value {
    let value: Value =
        serde_json::from_slice(&std::fs::read(path(&format!("{side}/{name}"))).unwrap()).unwrap();
    value["result"].clone()
}

const HEADS: [&str; 7] = [
    "session-head-owner",
    "session-head-granted-sender",
    "session-head-granted-starter",
    "session-head-planless-owner",
    "session-head-ownerless-legacy",
    "session-head-planless-nonowner",
    "session-head-ungranted",
];

/// Every file SHA256SUMS lists is present and verifies.
#[test]
fn the_turn_system_samples_are_complete_and_their_checksums_verify() {
    let sums = std::fs::read_to_string(path("SHA256SUMS")).unwrap();
    let mut count = 0;
    for line in sums.lines() {
        let (digest, name) = line.split_once("  ").unwrap();
        let bytes = std::fs::read(path(name)).unwrap();
        assert_eq!(format!("{:x}", Sha256::digest(&bytes)), digest, "{name}");
        count += 1;
    }
    assert_eq!(count, 56);
}

/// Both describe decoders accept the new mode, before and after.
#[test]
fn both_describe_decoders_accept_the_turn_system_mode() {
    for side in ["before", "after"] {
        let value = result(side, "role-describe.response.json");
        crate::app_reader::broca::checked_describe(&value)
            .unwrap_or_else(|| panic!("{side} checked"));
        let _: RoleDescribe = serde_json::from_value(value.clone())
            .unwrap_or_else(|error| panic!("{side} plain: {error}"));
    }
    let after = result("after", "role-describe.response.json");
    assert!(after["delivery_order_modes"]
        .as_array()
        .unwrap()
        .iter()
        .any(|mode| mode == "turn_system"));
}

/// Every head decodes, keeps consistent lineage metadata, and gives the same send grant
/// before and after, apart from the new mode inside a granted sender.
#[test]
fn every_head_decodes_and_its_send_grant_only_gains_the_mode() {
    use cortexkit_role_llm_runner::read::HeadMeta;
    for side in ["before", "after"] {
        let describe: RoleDescribe =
            serde_json::from_value(result(side, "role-describe.response.json")).unwrap();
        for head in HEADS {
            let value = result(side, &format!("{head}.response.json"));
            // Broca's recorded heads are 0.7 heads: held to 0.7's rule, then read as the
            // app reader reads them.
            let old: llm_runner_07::read::HeadMeta = serde_json::from_value(value.clone())
                .unwrap_or_else(|error| panic!("{side} {head}: {error}"));
            assert!(old.lineage_consistent(), "{side} {head}");
            let mut value = value;
            value["history_version"] = value["history_version"]
                .clone()
                .as_u64()
                .unwrap_or(0)
                .into();
            value["incarnation"] = value.get("incarnation").cloned().unwrap_or(json!(""));
            let meta: HeadMeta = serde_json::from_value(value)
                .unwrap_or_else(|error| panic!("{side} {head}: {error}"));
            let _ = send_grant(&meta, Some(&describe), false);
        }
    }
    let grant = |side: &str, head: &str| -> Option<Value> {
        let describe: RoleDescribe =
            serde_json::from_value(result(side, "role-describe.response.json")).unwrap();
        let meta: cortexkit_role_llm_runner::read::HeadMeta =
            serde_json::from_value(result(side, &format!("{head}.response.json"))).unwrap();
        match send_grant(&meta, Some(&describe), false) {
            SendGrant::Granted(sender) => Some(Value::Object(sender)),
            SendGrant::MayNotSend => Some(json!("may_not_send")),
            SendGrant::Unknown => None,
        }
    };
    for head in HEADS {
        let (mut before, after) = (grant("before", head), grant("after", head));
        if let (Some(Value::Object(before)), Some(Value::Object(after))) = (&mut before, &after) {
            let mut modes = before["modes"].as_array().cloned().unwrap_or_default();
            let at = modes
                .iter()
                .position(|mode| mode == "tool_result")
                .map_or(0, |at| at + 1);
            modes.insert(at, json!("turn_system"));
            before.insert("modes".into(), json!(modes));
            assert_eq!(
                Value::Object(before.clone()),
                Value::Object(after.clone()),
                "{head}"
            );
        } else {
            assert_eq!(before, after, "{head}");
        }
    }
}

/// The send reply decodes to the same shape, before and after. Each recording minted
/// its own run id, so only the id's presence is compared.
#[test]
fn the_send_reply_decodes_unchanged() {
    use cortexkit_role_llm_runner::send::SendReply;
    let decode = |side: &str| -> Value {
        let reply: SendReply = serde_json::from_value(result(side, "session-send.response.json"))
            .unwrap_or_else(|error| panic!("{side}: {error}"));
        let mut value = serde_json::to_value(reply).unwrap();
        assert!(value["run_id"].is_string(), "{side}: {value}");
        value["run_id"] = json!("run");
        value
    };
    assert_eq!(decode("before"), decode("after"));
}
