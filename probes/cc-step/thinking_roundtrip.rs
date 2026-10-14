//! Private-capture proof using the same decoder, normalization, and encoder as the gateway.
#![allow(dead_code)]
#[path = "__CK_MAP_PATH__"]
mod ck_map;

use broca_ck::{CkMessage, Role};
use broca_provider::families::{anthropic_decode, anthropic_encode::encode_messages};
use serde::Deserialize;
use serde_json::{json, value::RawValue, Value};
use sha2::{Digest, Sha256};
use std::{fs, path::PathBuf};

#[derive(Deserialize)]
struct Body {
    messages: Vec<Box<RawValue>>,
}
#[derive(Deserialize)]
struct Message {
    role: String,
    content: Box<RawValue>,
}
#[derive(Clone)]
struct SignedBlock {
    raw: Vec<u8>,
    kind: String,
}

// RawValue compares original JSON bytes, not a reserialized proxy for those bytes.
fn signed_blocks(messages: &[Box<RawValue>]) -> Vec<SignedBlock> {
    let mut found = Vec::new();
    for raw in messages {
        let message: Message = serde_json::from_str(raw.get()).expect("message shape");
        if message.role != "assistant" || !message.content.get().starts_with('[') {
            continue;
        }
        let blocks: Vec<Box<RawValue>> =
            serde_json::from_str(message.content.get()).expect("block array");
        for block in blocks {
            let value: Value = serde_json::from_str(block.get()).expect("block object");
            if matches!(
                value["type"].as_str(),
                Some("thinking" | "redacted_thinking")
            ) {
                found.push(SignedBlock {
                    raw: block.get().as_bytes().to_vec(),
                    kind: value["type"].as_str().unwrap().to_owned(),
                });
            }
        }
    }
    found
}
fn digest(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}
fn equal_blocks(expected: &[SignedBlock], actual: &[SignedBlock], check: &str) {
    assert_eq!(expected.len(), actual.len(), "{check}: block count differs");
    for (index, (a, b)) in expected.iter().zip(actual).enumerate() {
        assert!(a.raw == b.raw, "{check}: signed block {index} bytes differ");
    }
}

fn main() {
    let directory = PathBuf::from(std::env::args_os().nth(1).expect("capture directory"));
    let mut inputs: Vec<_> = fs::read_dir(&directory)
        .expect("capture directory readable")
        .map(|entry| entry.unwrap().path())
        .filter(|path| {
            path.file_name()
                .unwrap()
                .to_string_lossy()
                .ends_with("-req-body")
        })
        .collect();
    inputs.sort();
    assert!(!inputs.is_empty(), "no capture pairs reached");
    let mut checks = 0;
    let mut total = 0;
    let mut redacted = 0;
    for input in &inputs {
        let name = input.file_name().unwrap().to_string_lossy();
        let id = name.strip_suffix("-req-body").unwrap();
        assert!(
            id.chars().all(|c| c.is_ascii_digit()),
            "non-numeric capture id"
        );
        let ingress = fs::read(input).expect("ingress readable");
        let forwarded =
            fs::read(directory.join(format!("{id}-fwd-body"))).expect("forwarded body readable");
        let raw: Body = serde_json::from_slice(&ingress).expect("ingress JSON");
        let observed: Body = serde_json::from_slice(&forwarded).expect("forwarded JSON");
        let original = signed_blocks(&raw.messages);
        assert!(!original.is_empty(), "capture has no signed blocks");

        let decoded = anthropic_decode::decode(&ingress).expect("gateway decode");
        let mut messages: Vec<CkMessage> = decoded
            .messages
            .into_iter()
            .skip_while(|message| message.role == Role::System)
            .collect();
        assert_eq!(
            messages.len(),
            raw.messages.len(),
            "one-to-one ingress projection"
        );
        for message in &mut messages {
            ck_map::strip_transport_cache_directives(message);
        }
        // Exercise CK serialization used by the full-array wire DTO, not a fake codec.
        let submitted = serde_json::to_vec(&messages).expect("CK submit serialization");
        let returned: Vec<CkMessage> =
            serde_json::from_slice(&submitted).expect("CK response deserialization");
        let encoded = encode_messages(&returned).expect("gateway encode");
        let normalized = signed_blocks(&encoded);
        equal_blocks(&original, &normalized, "CK normalization/DTO/encode");
        checks += 1;
        let mut render = returned;
        ck_map::apply_cc_cache_markers(&mut render, 1, None).expect("bounded cache plan");
        let planned = signed_blocks(&encode_messages(&render).expect("planned encode"));
        equal_blocks(&original, &planned, "cache marker plan/encode");
        checks += 1;
        let wire = signed_blocks(&observed.messages);
        equal_blocks(&original, &wire, "observed ingress/final-forwarded");
        checks += 1;
        redacted += original
            .iter()
            .filter(|b| b.kind == "redacted_thinking")
            .count();
        total += original.len();
        println!(
            "{}",
            json!({
                "capture": id, "messages_in": raw.messages.len(),
                "messages_out": observed.messages.len(), "signed_blocks": original.len(),
                "blocks": original.iter().enumerate().map(|(i, b)| json!({
                    "block": i, "type": b.kind, "bytes_in": b.raw.len(),
                    "bytes_codec": normalized[i].raw.len(), "bytes_out": wire[i].raw.len(),
                    "sha256_in": digest(&b.raw), "sha256_codec": digest(&normalized[i].raw),
                    "sha256_out": digest(&wire[i].raw)
                })).collect::<Vec<_>>()
            })
        );
    }
    println!(
        "{}",
        json!({"pairs": inputs.len(), "checks_passed": checks,
        "signed_blocks": total, "redacted_thinking": redacted})
    );
}
