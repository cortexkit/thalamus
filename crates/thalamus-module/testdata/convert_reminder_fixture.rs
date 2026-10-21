//! Writes `role-describe-compaction-provider.json` from ck-mc's captured 0.3
//! describe, `role-describe-compaction-provider.ck-mc-0.3.json`, and prints both
//! files' SHA-256. Run it with
//! `cargo run -p thalamus-module --example convert-reminder-fixture`.
//! `README.md` beside this file says why the converted file exists.

#[path = "reminder_fixture_conversion.rs"]
mod conversion;

use sha2::{Digest, Sha256};

fn main() {
    let dir = concat!(env!("CARGO_MANIFEST_DIR"), "/testdata");
    let source = format!("{dir}/role-describe-compaction-provider.ck-mc-0.3.json");
    let target = format!("{dir}/role-describe-compaction-provider.json");
    let capture = std::fs::read(&source).unwrap_or_else(|e| panic!("{source}: {e}"));
    let value: serde_json::Value =
        serde_json::from_slice(&capture).unwrap_or_else(|e| panic!("{source}: {e}"));
    // Compact, like the capture, so the two files differ only where the conversion
    // changed a value.
    let converted = serde_json::to_string(&conversion::convert(&value)).unwrap();
    std::fs::write(&target, &converted).unwrap_or_else(|e| panic!("{target}: {e}"));
    println!("{:x}  {source}", Sha256::digest(&capture));
    println!("{:x}  {target}", Sha256::digest(converted.as_bytes()));
}
