//! The phone pins `test-vectors/phone-reader-broca-v1` and `phone-reader-broca-v2-keys` by
//! tag and checksum, so a file that changes after it is published must fail here before
//! anything else reads it.

use sha2::{Digest, Sha256};
use std::path::PathBuf;

const SET: &str = "test-vectors/phone-reader-broca-v1";
const KEYS: &str = "test-vectors/phone-reader-broca-v2-keys";

#[test]
fn the_broca_reader_samples_are_complete_and_their_checksums_verify() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(SET);
    let sums = std::fs::read_to_string(root.join("SHA256SUMS")).unwrap();
    let mut listed = Vec::new();
    for line in sums.lines() {
        let (digest, name) = line.split_once("  ").unwrap();
        let bytes = std::fs::read(root.join(name)).unwrap();
        assert_eq!(format!("{:x}", Sha256::digest(&bytes)), digest, "{name}");
        if name.ends_with(".json") {
            let _: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        }
        // The published set must never carry the recording machine's user name: every
        // home path in it is the redacted one.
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
    assert_eq!(listed.len(), 13);
}

/// The part-key set is recorded from the module's handlers over a fake Broca route;
/// `the_part_key_samples_are_what_the_handlers_answer` in `thalamus-harness-module`
/// compares every reply with these files. Here every file must match its checksum.
#[test]
fn the_part_key_samples_are_complete_and_their_checksums_verify() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(KEYS);
    let sums = std::fs::read_to_string(root.join("SHA256SUMS")).unwrap();
    let mut listed = Vec::new();
    for line in sums.lines() {
        let (digest, name) = line.split_once("  ").unwrap();
        let bytes = std::fs::read(root.join(name)).unwrap();
        assert_eq!(format!("{:x}", Sha256::digest(&bytes)), digest, "{name}");
        let _: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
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
    assert_eq!(listed.len(), 8);
}
