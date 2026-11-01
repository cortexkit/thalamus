//! Broca on runner contract 0.7.48 read through every Thalamus path that decodes the
//! replies it changes (`contract-0748-1101`).
//!
//! The samples under `thalamus-app-reader/tests/fixtures/broca/contract-0748-1101/` are
//! Broca's serve-path replies: `run.status` and `run.result` gaining `finish`, display
//! history rows naming a user message's `sender` for steers and queued sends, and
//! `session.read` with and without display facts. The reader decodes display history
//! pages; Stop reads only `state` from `run.status`; Thalamus never calls `run.result` on
//! Broca, nor asks it for display facts, so those files are checked for their checksums
//! and their shape only. Broca's own step records (`model-step.*`) are Broca's to read.

use super::*;
use sha2::{Digest, Sha256};

const FIXTURES: &str = "../thalamus-app-reader/tests/fixtures/broca/contract-0748-1101";

fn path(name: &str) -> std::path::PathBuf {
    std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join(FIXTURES)
        .join(name)
}

fn json(name: &str) -> Value {
    serde_json::from_slice(&std::fs::read(path(name)).unwrap()).unwrap()
}

/// Every data file `ALL-SHA256SUMS` lists is present and verifies. That file also lists
/// itself, with the digest of an empty file, as it was hashed while being written; that
/// line is skipped.
#[test]
fn the_contract_0748_samples_are_complete_and_their_checksums_verify() {
    let sums = std::fs::read_to_string(path("ALL-SHA256SUMS")).unwrap();
    let mut count = 0;
    for line in sums.lines() {
        let (digest, name) = line.split_once("  ").unwrap();
        let name = name.trim_start_matches("./");
        if name == "ALL-SHA256SUMS" {
            continue;
        }
        let bytes = std::fs::read(path(name)).unwrap();
        assert_eq!(format!("{:x}", Sha256::digest(&bytes)), digest, "{name}");
        count += 1;
    }
    assert_eq!(count, 42);
}

/// Every display history page decodes. The sender pages' user rows name their sender;
/// the display-facts page's user message came from no send, so its row names none.
#[test]
fn display_history_pages_decode_with_their_senders() {
    for name in [
        "display-facts-samples/history.json",
        "finish-sender-samples/sender/matrix/history.json",
        "finish-sender-samples/sender/owner-steer/history.json",
    ] {
        let value = json(name);
        let page: DisplayPage =
            serde_json::from_value(value.get("result").cloned().unwrap_or(value))
                .unwrap_or_else(|error| panic!("{name}: {error}"));
        assert!(!page.messages.is_empty(), "{name}");
        if !name.contains("/sender/") {
            continue;
        }
        assert!(
            page.messages
                .iter()
                .any(|entry| entry.row.role == "user" && entry.row.sender.is_some()),
            "{name}: no user row names its sender"
        );
    }
}

/// Stop reads only `state` from `run.status`; every family's reply still carries it.
/// `run.result` keeps its documented shape, though Thalamus never calls it on Broca.
#[test]
fn run_replies_keep_state_and_add_only_finish() {
    for family in [
        "AnthropicMessages",
        "BedrockConverse",
        "Gemini",
        "GoogleCodeAssist",
        "OpenAiChat",
        "OpenAiResponses",
        "OpenAiResponsesChatgpt",
    ] {
        let status = json(&format!(
            "finish-sender-samples/finish/{family}/run-status.json"
        ));
        assert!(status["result"]["state"].is_string(), "{family}");
        assert!(status["result"]["finish"].is_string(), "{family}");
        let result = json(&format!(
            "finish-sender-samples/finish/{family}/run-result.json"
        ));
        assert!(result["result"]["state"].is_string(), "{family}");
    }
}

/// No `role.describe` sample came with the set, so the describe from Broca's
/// `turn-system-1101` set gains the four capabilities its README names, and both
/// describe decoders read it.
#[test]
fn both_describe_decoders_accept_the_four_new_capabilities() {
    let mut value: Value = serde_json::from_slice(
        &std::fs::read(
            std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("../thalamus-app-reader/tests/fixtures/broca/turn-system-1101/after/role-describe.response.json"),
        )
        .unwrap(),
    )
    .unwrap();
    let value = value["result"].take();
    let mut value = value;
    let capabilities = value["capabilities"].as_array_mut().unwrap();
    for group in [
        "sender_succession",
        "read_display_facts",
        "finish_reason",
        "message_senders",
    ] {
        if !capabilities.iter().any(|g| g == group) {
            capabilities.push(json!(group));
        }
    }
    check_describe(&value).unwrap_or_else(|error| panic!("checked: {error:?}"));
    let plain: RoleDescribe =
        serde_json::from_value(value).unwrap_or_else(|error| panic!("plain: {error}"));
    assert!(plain.capabilities.iter().any(|g| g == "message_senders"));
}
