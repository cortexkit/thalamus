//! The phone pins the reader sample sets under `test-vectors/` by tag and checksum, so a
//! file that changes after it is published must fail here before anything else reads it.

use sha2::{Digest, Sha256};
use std::path::PathBuf;

/// Every file in the set matches its line in the set's `SHA256SUMS`, every file is
/// listed there, and every `.json` file parses. A published set must also never carry
/// the recording machine's user name, so every home path in it is the redacted one.
fn verify_published_set(set: &str, expected_files: usize) {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(set);
    let sums = std::fs::read_to_string(root.join("SHA256SUMS")).unwrap();
    let mut listed = Vec::new();
    for line in sums.lines() {
        let (digest, name) = line.split_once("  ").unwrap();
        let bytes = std::fs::read(root.join(name)).unwrap();
        assert_eq!(format!("{:x}", Sha256::digest(&bytes)), digest, "{name}");
        if name.ends_with(".json") {
            let _: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        }
        let text = String::from_utf8_lossy(&bytes);
        assert_eq!(
            text.matches("/Users/").count(),
            text.matches("/Users/user-redact/").count(),
            "{name}"
        );
        listed.push(name.to_string());
    }
    let mut present: Vec<String> = std::fs::read_dir(&root)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .filter(|name| name != "SHA256SUMS" && name != "README.md")
        .collect();
    present.sort();
    listed.sort();
    assert_eq!(listed, present, "every sample file is listed in SHA256SUMS");
    assert_eq!(listed.len(), expected_files);
}

#[test]
fn the_broca_reader_samples_are_complete_and_their_checksums_verify() {
    verify_published_set("test-vectors/phone-reader-broca-v1", 13);
}

/// The part-key set is recorded from the module's handlers over a fake Broca route;
/// `the_part_key_samples_are_what_the_handlers_answer` in `thalamus-harness-module`
/// compares every reply with these files. Here every file must match its checksum.
#[test]
fn the_part_key_samples_are_complete_and_their_checksums_verify() {
    verify_published_set("test-vectors/phone-reader-broca-v2-keys", 8);
}

#[test]
fn the_contract_valid_head_part_key_samples_are_complete_and_their_checksums_verify() {
    verify_published_set("test-vectors/phone-reader-broca-v3-keys", 8);
}

#[test]
fn the_contract_valid_head_session_fact_samples_are_complete_and_their_checksums_verify() {
    verify_published_set("test-vectors/phone-session-facts-v2", 7);
}

#[test]
fn contract_valid_head_samples_change_only_the_opaque_activity_token() {
    for (old, new, changed_files) in [
        ("phone-session-facts-v1", "phone-session-facts-v2", 2),
        (
            "phone-reader-broca-v2-keys",
            "phone-reader-broca-v3-keys",
            1,
        ),
    ] {
        let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("test-vectors");
        let old_sums = std::fs::read_to_string(root.join(old).join("SHA256SUMS")).unwrap();
        let mut changed = 0;
        for line in old_sums.lines() {
            let (_, name) = line.split_once("  ").unwrap();
            let before = std::fs::read(root.join(old).join(name)).unwrap();
            let after = std::fs::read(root.join(new).join(name)).unwrap();
            if before == after {
                continue;
            }
            let mut before: serde_json::Value = serde_json::from_slice(&before).unwrap();
            let mut after: serde_json::Value = serde_json::from_slice(&after).unwrap();
            for value in [&mut before, &mut after] {
                let reply = if value.get("result").is_some() {
                    &mut value["result"]
                } else {
                    value
                };
                let token = reply
                    .as_object_mut()
                    .unwrap()
                    .remove("activityToken")
                    .unwrap();
                assert!(token.as_str().unwrap().starts_with("broca-activity-"));
            }
            assert_eq!(before, after, "{old}/{name}: only activityToken may change");
            changed += 1;
        }
        assert_eq!(changed, changed_files, "{old} -> {new}");
    }
}

/// Live text recorded from a real Broca worker through the production module. Its
/// README says what each file shows.
#[test]
fn the_broca_live_text_samples_are_complete_and_their_checksums_verify() {
    verify_published_set("test-vectors/phone-reader-broca-live-v1", 91);
}

/// Sends, session details and message times recorded from real Broca workers
/// through the production module. Its README says what each file shows.
#[test]
fn the_broca_send_samples_are_complete_and_their_checksums_verify() {
    verify_published_set("test-vectors/phone-reader-broca-sends-v1", 20);
}

/// Pages recorded from a Broca worker that ran before Broca recorded write times
/// and from one started after. Its README says what each file shows.
#[test]
fn the_broca_completion_samples_are_complete_and_their_checksums_verify() {
    verify_published_set("test-vectors/phone-reader-broca-completion-v1", 10);
}

/// The property the completion set was recorded to show: every assistant row says
/// when it finished, and no other row carries completion members.
#[test]
fn every_recorded_broca_assistant_row_carries_its_completion_time() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("test-vectors/phone-reader-broca-completion-v1");
    for name in [
        "02-old-newest-page.json",
        "03-old-older-page.json",
        "04-new-newest-page.json",
        "05-new-older-page.json",
    ] {
        let page: serde_json::Value =
            serde_json::from_slice(&std::fs::read(root.join(name)).unwrap()).unwrap();
        let rows = page["result"]["messages"].as_array().unwrap();
        assert!(rows.iter().any(|row| row["role"] == "assistant"), "{name}");
        for row in rows {
            if row["role"] == "assistant" {
                assert_eq!(row["completedAtMs"], row["createdAtMs"], "{name}");
                assert!(row["completedAtMs"].is_i64(), "{name}");
            } else {
                assert!(row.get("completedAtMs").is_none(), "{name}");
            }
            assert!(row.get("completion").is_none(), "{name}");
        }
    }
}
