use super::*;
use crate::d5_normalize::{normalize_provider_block, normalize_scalar_content, CanonicalBlock};
use crate::d5_protocol::{
    BlockKind, Digest, LineageEdge, ManifestV1, Mid, ReceiptV1, Role, WireBytes,
};
use crate::d5_returned::{ReturnedBlockV1, ReturnedMessageViewV1};
use rusqlite::Connection;
use serde::Deserialize;
use serde_json::{json, value::RawValue, Value};
use sha2::Sha256;
use std::path::{Path, PathBuf};
use std::process::Command;

const OUTPUT_ENV: &str = "THALAMUS_D5_CANONICAL_TRANSFER_OUTPUT";
const AUDIT_ENV: &str = "THALAMUS_D5_CANONICAL_TRANSFER_AUDIT";
const INPUT_SHA256: &str = "3db608a76607eeac1046fe091578da07660f65285ae5445f4eff4975e09bdaa6";
const NORMALIZATION_FIXTURE_SHA256: &str =
    "f3403a17b855d2ade6d7aa1cbd0478c56ab4fd6c94576d8489154212dbd619e2";
const MC_SOURCE_COMMIT: &str = "4f0808d347cb0841a17c0bd88571b0ce7e69cd89";
const GENERATOR_SOURCE_PATH: &str =
    "crates/thalamus-core/tests/support/d5_canonical_transfer_bridge.rs";
const D5_STORE_SOURCE_PATH: &str = "crates/thalamus-core/src/mid/d5_store.rs";
const INPUT_BYTES: &[u8] = include_bytes!(
    "../../../../docs/contracts/d5-preservation/canonical-transfer-bridge/input-algebra.json"
);
const NORMALIZATION_FIXTURE_BYTES: &[u8] = include_bytes!(
    "../../../../docs/contracts/d5-preservation/855193ccd/canonical-json-vectors-compact-v1.json"
);

#[derive(Deserialize)]
struct NormalizationFixture {
    vectors: Vec<CanonicalVector>,
    block_aware_vectors: Vec<BlockVector>,
}

#[derive(Deserialize)]
struct CanonicalVector {
    name: String,
    input: Box<RawValue>,
    expected_utf8: String,
}

#[derive(Deserialize)]
struct BlockVector {
    name: String,
    input_json: String,
    expected_kind: String,
    expected_utf8: String,
    context: String,
    role: String,
}

struct GeneratedPayload {
    record: Value,
    normalized: CanonicalBlock,
}

struct PayloadContext {
    payload_id: String,
    owner_domain: &'static str,
    owner_derivation: Value,
    carrier: Value,
    cross_check_api: Option<&'static str>,
    returned_view_application: Value,
}

#[derive(Default)]
struct GenerationStats {
    payload_occurrences: usize,
    provider_normalizations: usize,
    scalar_normalizations: usize,
    returned_view_validations: usize,
    checked_domain_preimages: usize,
}

#[test]
fn d5_canonical_transfer_bridge_matches_checked_artifacts() {
    assert_eq!(sha256_hex(INPUT_BYTES), INPUT_SHA256);
    assert_eq!(
        sha256_hex(NORMALIZATION_FIXTURE_BYTES),
        NORMALIZATION_FIXTURE_SHA256
    );

    cross_check_independent_normalization_fixture();
    let input: Value = serde_json::from_slice(INPUT_BYTES).expect("parse copied owner algebra");
    validate_owner_verdict_literals(&input);
    let (payload, stats) = build_payload_artifact(&input);
    let payload_bytes = pretty_json(&payload);

    let output_provenance = std::env::var_os(OUTPUT_ENV).map(|output| {
        let provenance = git_provenance();
        assert!(
            !provenance.1,
            "artifact generation requires a clean committed source tree"
        );
        let output = PathBuf::from(output);
        std::fs::create_dir_all(&output)
            .unwrap_or_else(|error| panic!("create {}: {error}", output.display()));
        std::fs::write(output.join("canonical-payloads.json"), &payload_bytes)
            .unwrap_or_else(|error| panic!("write canonical payloads: {error}"));
        provenance
    });

    let checked_payload_path = artifact_dir().join("canonical-payloads.json");
    let checked_payload = std::fs::read(&checked_payload_path)
        .unwrap_or_else(|error| panic!("read {}: {error}", checked_payload_path.display()));
    assert_eq!(
        checked_payload, payload_bytes,
        "checked canonical payloads drifted"
    );

    if let Some(provenance) = output_provenance {
        let manifest = build_manifest(&payload_bytes, &stats, provenance);
        audit_historical_source_bytes(&manifest);
        let output = PathBuf::from(std::env::var_os(OUTPUT_ENV).expect("output env disappeared"));
        std::fs::write(output.join("manifest.json"), pretty_json(&manifest))
            .unwrap_or_else(|error| panic!("write manifest: {error}"));
    }

    let manifest = validate_checked_manifest(&payload_bytes, &stats);
    if let Some(value) = std::env::var_os(AUDIT_ENV) {
        assert_eq!(value, "1", "{AUDIT_ENV} must be exactly 1 when enabled");
        audit_historical_source_bytes(&manifest);
    }
}

fn build_payload_artifact(input: &Value) -> (Value, GenerationStats) {
    let vectors = input["vectors"].as_array().expect("owner vectors array");
    assert_eq!(vectors.len(), 10);
    let mut generated_vectors = Vec::with_capacity(vectors.len());
    let mut stats = GenerationStats::default();

    for vector in vectors {
        let vector_id = vector["id"].as_str().expect("vector id");
        let mut payloads = Vec::new();
        let mut returned_arrays = Vec::new();
        let mut owner_coordinates = serde_json::Map::new();

        for side in ["held_m1", "successor_m2"] {
            let message = &vector[side]["message"];
            let block = &vector[side]["block"];
            let role = message["role"].as_str().expect("owner message role");
            let source_bytes = checked_block_derivation(vector, side, "source");
            let served_bytes = checked_block_derivation(vector, side, "served");
            stats.checked_domain_preimages += 2;

            let source = message_payload(
                format!("{side}.source"),
                "source",
                role,
                &source_bytes,
                vector["source_derivation"][side].clone(),
                json!({
                    "reason": "source material is not a returned block",
                    "status": "not_applicable"
                }),
            );
            let served = message_payload(
                format!("{side}.served"),
                "served",
                role,
                &served_bytes,
                vector["served_derivation"][side].clone(),
                json!({
                    "constructed_returned_array": side,
                    "status": "included"
                }),
            );
            stats.payload_occurrences += 2;
            stats.provider_normalizations += 2;
            stats.scalar_normalizations += 2;

            owner_coordinates.insert(side.to_owned(), owner_coordinates_for(message, block));
            let returned = returned_view(message, &served.normalized);
            validate_through_private_returned_path(message, block, &returned, vector_id, side);
            stats.returned_view_validations += 1;
            returned_arrays.push(json!({
                "captured_traffic": false,
                "classification": "constructed_test_carrier",
                "messages": [{
                    "enumerated_position": 0,
                    "original_manifest_block_index": block["index"],
                    "original_native_position": message["native_position"],
                    "view": returned_view_json(&returned)
                }],
                "owner_metadata_side": side,
                "position_rule": "ReturnedMessageViewV1 position is the zero-based array index; the owner native_position and manifest block index remain separate above.",
                "validation": {
                    "carrier_conformance": "passed",
                    "manifest": {
                        "applied_unit": null,
                        "classification": "constructed_frozen_validation_manifest",
                        "owner_transfer_manifest": false,
                        "source_equals_served": true
                    },
                    "owner_expected_verdict_relation": "none; this check does not execute or corroborate the owner transfer predicate",
                    "path": "mid::d5_store::validate_carry_pass",
                    "scope": "constructed returned identity, role, ordinal, block order, and normalizer-produced bytes against the constructed frozen manifest only"
                },
                "view_type": "thalamus_core::d5_returned::ReturnedMessageViewV1"
            }));
            payloads.push(source.record);
            payloads.push(served.record);
        }

        for (unit_position, unit) in vector["unit_evidence"]
            .as_array()
            .expect("unit evidence array")
            .iter()
            .enumerate()
        {
            let bytes = checked_unit_derivation(unit);
            stats.checked_domain_preimages += 2;
            let unit_payload = scalar_payload(
                format!("unit_evidence[{unit_position}].projection"),
                &bytes,
                unit["digest_derivation"].clone(),
                json!({
                    "reason": "the owner unit evidence supplies a locator but no enclosing returned-message role, ordinal, or synthetic stamp; constructing a ReturnedMessageViewV1 would invent them",
                    "status": "not_constructed"
                }),
            );
            stats.payload_occurrences += 1;
            stats.scalar_normalizations += 1;
            payloads.push(unit_payload.record);
        }

        generated_vectors.push(json!({
            "constructed_returned_arrays": returned_arrays,
            "id": vector_id,
            "owner_coordinates": owner_coordinates,
            "owner_expected_verdict": vector["expected"],
            "payloads": payloads
        }));
    }

    assert_eq!(stats.payload_occurrences, 45);
    assert_eq!(stats.provider_normalizations, 40);
    assert_eq!(stats.scalar_normalizations, 45);
    assert_eq!(stats.returned_view_validations, 20);
    assert_eq!(stats.checked_domain_preimages, 50);

    (
        json!({
            "carrier_policy": {
                "message_backed_payloads": "constructed standard provider text blocks normalized with normalize_provider_block and cross-checked with normalize_scalar_content",
                "returned_view_validation": {
                    "applied_unit": null,
                    "manifest_classification": "constructed_frozen_validation_manifest",
                    "owner_side_labels_are_metadata_only": true,
                    "owner_transfer_predicate_exercised": false,
                    "source_equals_served": true
                },
                "source_classification": "constructed test carriers, not captured provider or HTTP traffic",
                "unit_payloads": "constructed scalar-content carriers normalized with normalize_scalar_content because the owner evidence does not supply an enclosing returned-message role"
            },
            "claims": {
                "does_not_establish": [
                    "owner transfer verdict correctness or corroboration",
                    "a held_m1 or successor_m2 transfer manifest",
                    "full HTTP transport or custody evidence",
                    "production adapter behavior",
                    "transfer authorization"
                ],
                "establishes": [
                    "byte-exact owner input handoff",
                    "normalizer-produced canonical payload bytes",
                    "constructed ReturnedMessageViewV1 conformance against a constructed frozen validation manifest through the existing private validator",
                    "owner source, served, and unit-projection digest/preimage consistency"
                ]
            },
            "input": {
                "byte_len": INPUT_BYTES.len(),
                "copied_byte_exact": true,
                "mc_source_commit": MC_SOURCE_COMMIT,
                "path": "input-algebra.json",
                "schema": input["schema"],
                "sha256": INPUT_SHA256,
                "verdict_authority": "owner-authored literals copied unchanged; no verdict is derived from Thalamus normalization or returned-view validation"
            },
            "schema": "thalamus.d5.canonical-transfer-bridge.v1",
            "vectors": generated_vectors
        }),
        stats,
    )
}

fn message_payload(
    payload_id: String,
    owner_domain: &str,
    role: &str,
    bytes: &[u8],
    owner_derivation: Value,
    returned_view_application: Value,
) -> GeneratedPayload {
    let text = std::str::from_utf8(bytes).expect("owner algebra is UTF-8");
    let encoded_text = serde_json::to_string(text).expect("encode carrier text");
    let provider_json = format!(r#"{{"type":"text","text":{encoded_text}}}"#);
    let raw = RawValue::from_string(provider_json.clone()).expect("valid provider text carrier");
    let provider = normalize_provider_block(role, &raw).expect("normalize provider text carrier");
    let scalar = normalize_scalar_content(text);
    assert_eq!(provider.kind, BlockKind::Text);
    assert_eq!(provider.kind, scalar.kind);
    assert_eq!(provider.bytes, scalar.bytes);

    let record = payload_record(
        PayloadContext {
            payload_id,
            owner_domain: match owner_domain {
                "source" => "source",
                "served" => "served",
                _ => unreachable!("message payload domain"),
            },
            owner_derivation,
            carrier: json!({
                "captured_traffic": false,
                "provider_block_bytes_base64": base64(provider_json.as_bytes()),
                "provider_block_utf8": provider_json,
                "representation": "constructed_standard_provider_text_block",
                "role": role
            }),
            cross_check_api: Some("normalize_scalar_content"),
            returned_view_application,
        },
        bytes,
        &provider,
    );
    GeneratedPayload {
        record,
        normalized: provider,
    }
}

fn scalar_payload(
    payload_id: String,
    bytes: &[u8],
    owner_derivation: Value,
    returned_view_application: Value,
) -> GeneratedPayload {
    let text = std::str::from_utf8(bytes).expect("owner unit algebra is UTF-8");
    let normalized = normalize_scalar_content(text);
    assert_eq!(normalized.kind, BlockKind::Text);
    let record = payload_record(
        PayloadContext {
            payload_id,
            owner_domain: "unit_projection",
            owner_derivation,
            carrier: json!({
                "captured_traffic": false,
                "content_utf8": text,
                "representation": "constructed_scalar_message_content",
                "role": null
            }),
            cross_check_api: None,
            returned_view_application,
        },
        bytes,
        &normalized,
    );
    GeneratedPayload { record, normalized }
}

fn payload_record(context: PayloadContext, original: &[u8], normalized: &CanonicalBlock) -> Value {
    json!({
        "carrier": context.carrier,
        "normalization": {
            "api": if context.cross_check_api.is_some() { "normalize_provider_block" } else { "normalize_scalar_content" },
            "bytes_base64": base64(&normalized.bytes),
            "byte_len": normalized.bytes.len(),
            "cross_check_api": context.cross_check_api,
            "kind": normalized.kind,
            "raw_untagged_sha256": sha256_hex(&normalized.bytes),
            "utf8": std::str::from_utf8(&normalized.bytes).expect("canonical text block is UTF-8")
        },
        "original_algebra": {
            "bytes_base64": base64(original),
            "byte_len": original.len(),
            "encoding": "UTF-8",
            "raw_untagged_sha256": sha256_hex(original),
            "utf8": std::str::from_utf8(original).expect("owner algebra is UTF-8")
        },
        "owner_derivation": context.owner_derivation,
        "owner_digest_domain": context.owner_domain,
        "payload_id": context.payload_id,
        "returned_view_application": context.returned_view_application
    })
}

fn returned_view(message: &Value, normalized: &CanonicalBlock) -> ReturnedMessageViewV1 {
    ReturnedMessageViewV1 {
        harness_id: Some(
            serde_json::from_value::<Mid>(message["native_mid"].clone()).expect("owner native_mid"),
        ),
        ordinal: Some(message["ordinal"].as_u64().expect("owner ordinal")),
        synthetic: false,
        role: serde_json::from_value::<Role>(message["role"].clone()).expect("owner role"),
        blocks: vec![ReturnedBlockV1 {
            index: 0,
            kind: normalized.kind.clone(),
            bytes: normalized.bytes.clone(),
        }],
    }
}

fn returned_view_json(view: &ReturnedMessageViewV1) -> Value {
    json!({
        "blocks": view.blocks.iter().map(|block| json!({
            "bytes_base64": base64(&block.bytes),
            "index": block.index,
            "kind": block.kind
        })).collect::<Vec<_>>(),
        "harness_id": view.harness_id,
        "ordinal": view.ordinal,
        "role": view.role,
        "synthetic": view.synthetic
    })
}

fn owner_coordinates_for(message: &Value, block: &Value) -> Value {
    json!({
        "manifest_block_index": block["index"],
        "manifest_block_kind": block["kind"],
        "message_ordinal": message["ordinal"],
        "native_mid": message["native_mid"],
        "native_position": message["native_position"],
        "predecessor_identity": block["predecessor_identity"],
        "provenance": block["provenance"],
        "role": message["role"],
        "source_ordinal": block["predecessor_identity"]["ordinal"],
        "tool_links": block["tool_links"]
    })
}

fn validate_through_private_returned_path(
    message: &Value,
    owner_block: &Value,
    returned: &ReturnedMessageViewV1,
    vector_id: &str,
    side: &str,
) {
    let (mut receipt, edge) = validation_receipt();
    let bytes = &returned.blocks[0].bytes;
    let manifest: ManifestV1 = serde_json::from_value(json!({
        "encoding_version": 1,
        "messages": [{
            "blocks": [{
                "applied_unit": null,
                "index": 0,
                "kind": returned.blocks[0].kind,
                "predecessor_identity": owner_block["predecessor_identity"],
                "provenance": owner_block["provenance"],
                "served": {
                    "len": bytes.len(),
                    "sha256": domain_digest("mc.d5.block.served.v1", bytes)
                },
                "source": {
                    "len": bytes.len(),
                    "sha256": domain_digest("mc.d5.block.source.v1", bytes)
                },
                "tool_links": []
            }],
            "native_mid": message["native_mid"],
            "native_position": message["native_position"],
            "ordinal": message["ordinal"],
            "role": message["role"]
        }],
        "normalization_version": 1,
        "schema_version": 1
    }))
    .unwrap_or_else(|error| panic!("{vector_id} {side}: construct validation manifest: {error}"));
    receipt.manifest = Some(manifest);
    receipt
        .refs
        .as_mut()
        .expect("validation refs")
        .manifest_digest = manifest_digest(receipt.manifest.as_ref().expect("validation manifest"));
    let proof = final_audit_tests::frozen_proof(&receipt, &edge, 1);
    let connection = Connection::open_in_memory().expect("open validation connection");
    let discharged = validate_carry_pass(
        &connection,
        &receipt,
        &edge,
        None,
        &proof,
        std::slice::from_ref(returned),
        None,
    )
    .unwrap_or_else(|error| panic!("{vector_id} {side}: private returned-view path: {error}"));
    assert!(
        !discharged,
        "frozen returned-view check cannot discharge custody"
    );
}

fn validation_receipt() -> (ReceiptV1, LineageEdge) {
    let (_directory, _descriptor, store) = tests::new_store();
    let positions = tests::issue(&store, 1);
    let attempt = tests::persist_attempt(
        &store,
        &tests::attempt("canonical-bridge", "11", "canonical-bridge", positions),
    )
    .expect("persist validation attempt");
    let receipt = tests::sealed_receipt(&attempt, &tests::ticket(1));
    let edge = tests::edge(&attempt, &receipt);
    (receipt, edge)
}

fn checked_block_derivation(vector: &Value, side: &str, domain: &str) -> Vec<u8> {
    let derivation_key = format!("{domain}_derivation");
    let derivation = &vector[derivation_key.as_str()][side];
    let expected_tag = format!("mc.d5.block.{domain}.v1");
    assert_eq!(derivation["tag"], expected_tag);
    assert_eq!(derivation["encoding_version"], 1);
    let bytes = decode_base64_value(&derivation["bytes_base64"]);
    let preimage = block_preimage(&expected_tag, 1, &bytes);
    assert_eq!(derivation["preimage_hex"], hex(&preimage));
    assert_eq!(derivation["sha256"], sha256_hex(&preimage));
    assert_eq!(vector[side]["block"][domain]["len"], bytes.len() as u64);
    assert_eq!(
        vector[side]["block"][domain]["sha256"],
        derivation["sha256"]
    );
    bytes
}

fn checked_unit_derivation(unit: &Value) -> Vec<u8> {
    let bytes = decode_base64_value(&unit["projection"]["bytes_base64"]);
    assert_eq!(
        unit["projection"]["locator"], unit["record"]["locator"],
        "unit projection and record locators"
    );
    assert_eq!(
        decode_base64_value(&unit["digest_derivation"]["bytes_base64"]),
        bytes
    );

    let served = &unit["digest_derivation"]["served"];
    let served_preimage = block_preimage(
        served["tag"].as_str().expect("served tag"),
        served["encoding_version"].as_u64().expect("served version") as u32,
        &bytes,
    );
    assert_eq!(served["tag"], "mc.d5.block.served.v1");
    assert_eq!(served["preimage_hex"], hex(&served_preimage));
    assert_eq!(served["sha256"], sha256_hex(&served_preimage));

    let unit_projection = &unit["digest_derivation"]["unit_projection"];
    let unit_preimage = unit_projection_preimage(
        unit_projection["tag"].as_str().expect("unit tag"),
        unit_projection["encoding_version"]
            .as_u64()
            .expect("unit version") as u32,
        unit["record"]["unit"].as_str().expect("unit key"),
        unit["row_version"].as_u64().expect("unit row version"),
        &bytes,
    );
    assert_eq!(unit_projection["tag"], "mc.d5.unit-projection.v1");
    assert_eq!(unit_projection["preimage_hex"], hex(&unit_preimage));
    assert_eq!(unit_projection["sha256"], sha256_hex(&unit_preimage));
    assert_eq!(unit["record"]["sha256"], unit_projection["sha256"]);
    bytes
}

fn block_preimage(tag: &str, version: u32, bytes: &[u8]) -> Vec<u8> {
    let mut preimage = Vec::new();
    preimage.extend_from_slice(&(tag.len() as u32).to_be_bytes());
    preimage.extend_from_slice(tag.as_bytes());
    preimage.extend_from_slice(&version.to_be_bytes());
    preimage.extend_from_slice(&(bytes.len() as u64).to_be_bytes());
    preimage.extend_from_slice(bytes);
    preimage
}

fn unit_projection_preimage(
    tag: &str,
    version: u32,
    unit: &str,
    row_version: u64,
    bytes: &[u8],
) -> Vec<u8> {
    let mut preimage = Vec::new();
    preimage.extend_from_slice(&(tag.len() as u32).to_be_bytes());
    preimage.extend_from_slice(tag.as_bytes());
    preimage.extend_from_slice(&version.to_be_bytes());
    preimage.extend_from_slice(&(unit.len() as u64).to_be_bytes());
    preimage.extend_from_slice(unit.as_bytes());
    preimage.extend_from_slice(&row_version.to_be_bytes());
    preimage.extend_from_slice(&(bytes.len() as u64).to_be_bytes());
    preimage.extend_from_slice(bytes);
    preimage
}

fn domain_digest(tag: &str, bytes: &[u8]) -> Digest {
    Digest::new(sha256_hex(&block_preimage(tag, 1, bytes))).expect("valid domain digest")
}

fn validate_owner_verdict_literals(input: &Value) {
    let expected = [
        ("V01_frozen_twice_inherited", "ACCEPT", None, None),
        ("V02_none_to_some", "ACCEPT", None, None),
        ("V03_some_to_some", "ACCEPT", None, None),
        (
            "V04_some_to_none",
            "REFUSE",
            Some(503),
            Some("d5_carry_proof_mismatch"),
        ),
        (
            "V05_missing_current_unit",
            "REFUSE",
            Some(503),
            Some("d5_carry_proof_mismatch"),
        ),
        (
            "V06_source_substitution",
            "REFUSE",
            Some(503),
            Some("d5_carry_proof_mismatch"),
        ),
        (
            "V07_frozen_changed_served",
            "REFUSE",
            Some(503),
            Some("d5_carry_proof_mismatch"),
        ),
        (
            "V08_origin_uses_predecessor_identity",
            "REFUSE",
            Some(503),
            Some("d5_carry_proof_mismatch"),
        ),
        (
            "V09_predecessor_uses_serving_identity",
            "REFUSE",
            Some(503),
            Some("d5_carry_proof_mismatch"),
        ),
        ("V10_per_hop_mid_reallocation", "ACCEPT", None, None),
    ];
    let vectors = input["vectors"].as_array().expect("owner vectors array");
    assert_eq!(vectors.len(), expected.len());
    for (vector, (id, outcome, status, error_code)) in vectors.iter().zip(expected) {
        assert_eq!(vector["id"], id);
        assert_eq!(vector["expected"]["outcome"], outcome);
        assert_eq!(vector["expected"]["http_status"].as_u64(), status);
        assert_eq!(vector["expected"]["error_code"].as_str(), error_code);
    }
}

fn cross_check_independent_normalization_fixture() {
    let fixture: NormalizationFixture = serde_json::from_slice(NORMALIZATION_FIXTURE_BYTES)
        .expect("parse independent normalization fixture");
    assert_eq!(fixture.vectors.len(), 31);
    for vector in fixture.vectors {
        let raw = RawValue::from_string(format!(
            "{{\"type\":\"tool_use\",\"id\":\"u\",\"name\":\"n\",\"input\":{}}}",
            vector.input.get()
        ))
        .unwrap_or_else(|error| panic!("{}: construct JSON carrier: {error}", vector.name));
        let normalized = normalize_provider_block("assistant", &raw)
            .unwrap_or_else(|error| panic!("{}: normalize JSON fixture: {error}", vector.name));
        let expected = format!("{{\"input\":{},\"name\":\"n\"}}", vector.expected_utf8);
        assert_eq!(normalized.kind, BlockKind::ToolUse, "{}", vector.name);
        assert_eq!(normalized.bytes, expected.as_bytes(), "{}", vector.name);
    }

    assert_eq!(fixture.block_aware_vectors.len(), 18);
    for vector in fixture.block_aware_vectors {
        let (role, input_json, expected_kind, expected_bytes) = if vector.context == "top_level" {
            (
                vector.role.as_str(),
                vector.input_json.clone(),
                vector.expected_kind.as_str(),
                vector.expected_utf8.clone(),
            )
        } else {
            assert_eq!(vector.context, "tool_result_child", "{}", vector.name);
            assert_eq!(vector.expected_kind, "opaque", "{}", vector.name);
            (
                "user",
                format!(
                    "{{\"type\":\"tool_result\",\"tool_use_id\":\"outer\",\"content\":[{}]}}",
                    vector.input_json
                ),
                "tool_result",
                format!("{{\"content\":[{}]}}", vector.expected_utf8),
            )
        };
        let raw = RawValue::from_string(input_json)
            .unwrap_or_else(|error| panic!("{}: construct boundary carrier: {error}", vector.name));
        let normalized = normalize_provider_block(role, &raw)
            .unwrap_or_else(|error| panic!("{}: normalize boundary fixture: {error}", vector.name));
        assert_eq!(
            kind_name(&normalized.kind),
            expected_kind,
            "{}",
            vector.name
        );
        assert_eq!(
            normalized.bytes,
            expected_bytes.as_bytes(),
            "{}",
            vector.name
        );
    }
}

fn kind_name(kind: &BlockKind) -> &str {
    match kind {
        BlockKind::Text => "text",
        BlockKind::Reasoning => "reasoning",
        BlockKind::RedactedReasoning => "redacted_reasoning",
        BlockKind::ToolUse => "tool_use",
        BlockKind::ToolResult => "tool_result",
        BlockKind::Image => "image",
        BlockKind::Document => "document",
        BlockKind::Other { .. } => "opaque",
    }
}

fn build_manifest(
    payload_bytes: &[u8],
    stats: &GenerationStats,
    provenance: (String, bool),
) -> Value {
    let readme = std::fs::read(artifact_dir().join("README.md")).expect("read bridge README");
    let historical_sources = [GENERATOR_SOURCE_PATH, D5_STORE_SOURCE_PATH].map(|path| {
        let bytes = std::fs::read(repo_root().join(path))
            .unwrap_or_else(|error| panic!("read historical source {path}: {error}"));
        file_record(path, &bytes)
    });
    json!({
        "artifacts": [
            file_record("input-algebra.json", INPUT_BYTES),
            file_record("canonical-payloads.json", payload_bytes),
            file_record("README.md", &readme)
        ],
        "historical_source_provenance": {
            "classification": "historical_generation_provenance",
            "default_check": "record schema only; no Git command or historical object access",
            "explicit_audit_environment": AUDIT_ENV,
            "files": historical_sources,
            "source_commit": provenance.0,
            "source_byte_verification": "Generation and the explicit audit check these hashes against Git blobs at source_commit. The default conformance test does not claim to validate historical bytes.",
            "working_tree_modified_before_output": provenance.1
        },
        "independent_cross_check": {
            "canonical_json_and_numeric_vectors": 31,
            "decoded_boundary_vectors": 18,
            "disagreements": [],
            "path": "docs/contracts/d5-preservation/855193ccd/canonical-json-vectors-compact-v1.json",
            "sha256": NORMALIZATION_FIXTURE_SHA256
        },
        "schema": "thalamus.d5.canonical-transfer-bridge-manifest.v1",
        "source": {
            "authorized_read_only_path": "/Users/sampleuser/.local/share/cortexkit/thalamus/verification/inherited-vector-check-4f0808/tests/fixtures/d5-specimen/d5-inherited-transfer-vectors-v1.json",
            "copied_as": "input-algebra.json",
            "copy_was_byte_exact": true,
            "mc_commit": MC_SOURCE_COMMIT,
            "sha256": INPUT_SHA256
        },
        "verification_scope": {
            "checked_domain_preimages": stats.checked_domain_preimages,
            "owner_verdict_literals": 10,
            "payload_occurrences": stats.payload_occurrences,
            "provider_normalizations": stats.provider_normalizations,
            "returned_view_validation_fixture": "constructed frozen manifest with source=served and applied_unit=None; owner transfer predicate not exercised",
            "returned_view_validations": stats.returned_view_validations,
            "scalar_normalizations": stats.scalar_normalizations,
            "test": "d5_canonical_transfer_bridge_matches_checked_artifacts"
        },
        "verification_status": {
            "historical_source_bytes_verified_by_default": false,
            "historical_source_audit_environment": AUDIT_ENV,
            "no_production_behavior_api_or_schema_change": true,
            "normal_test_requires_environment": false,
            "normal_test_requires_git_history": false,
            "output_requires_explicit_environment": OUTPUT_ENV,
            "owner_transfer_predicate_exercised": false,
            "transfer_authorization": false
        }
    })
}

fn validate_checked_manifest(payload_bytes: &[u8], stats: &GenerationStats) -> Value {
    let path = artifact_dir().join("manifest.json");
    let bytes =
        std::fs::read(&path).unwrap_or_else(|error| panic!("read {}: {error}", path.display()));
    let manifest: Value = serde_json::from_slice(&bytes).expect("parse bridge manifest");
    assert_eq!(
        manifest["schema"],
        "thalamus.d5.canonical-transfer-bridge-manifest.v1"
    );
    assert_eq!(manifest["source"]["sha256"], INPUT_SHA256);
    assert_eq!(manifest["source"]["mc_commit"], MC_SOURCE_COMMIT);
    assert_eq!(manifest["source"]["copy_was_byte_exact"], true);
    assert_eq!(
        manifest["independent_cross_check"]["sha256"],
        NORMALIZATION_FIXTURE_SHA256
    );
    assert_eq!(
        manifest["independent_cross_check"]["disagreements"],
        json!([])
    );
    validate_historical_source_record(&manifest);
    assert_eq!(
        manifest["verification_scope"],
        json!({
            "checked_domain_preimages": stats.checked_domain_preimages,
            "owner_verdict_literals": 10,
            "payload_occurrences": stats.payload_occurrences,
            "provider_normalizations": stats.provider_normalizations,
            "returned_view_validation_fixture": "constructed frozen manifest with source=served and applied_unit=None; owner transfer predicate not exercised",
            "returned_view_validations": stats.returned_view_validations,
            "scalar_normalizations": stats.scalar_normalizations,
            "test": "d5_canonical_transfer_bridge_matches_checked_artifacts"
        })
    );
    assert_eq!(
        manifest["verification_status"]["normal_test_requires_git_history"],
        false
    );
    assert_eq!(
        manifest["verification_status"]["historical_source_bytes_verified_by_default"],
        false
    );
    assert_eq!(
        manifest["verification_status"]["historical_source_audit_environment"],
        AUDIT_ENV
    );
    assert_manifest_file(&manifest, "input-algebra.json", INPUT_BYTES);
    assert_manifest_file(&manifest, "canonical-payloads.json", payload_bytes);
    let readme = std::fs::read(artifact_dir().join("README.md")).expect("read bridge README");
    assert_manifest_file(&manifest, "README.md", &readme);
    manifest
}

fn validate_historical_source_record(manifest: &Value) {
    let provenance = &manifest["historical_source_provenance"];
    assert_eq!(
        provenance["classification"],
        "historical_generation_provenance"
    );
    assert_eq!(
        provenance["default_check"],
        "record schema only; no Git command or historical object access"
    );
    assert_eq!(provenance["explicit_audit_environment"], AUDIT_ENV);
    assert_eq!(
        provenance["source_byte_verification"],
        "Generation and the explicit audit check these hashes against Git blobs at source_commit. The default conformance test does not claim to validate historical bytes."
    );
    assert_eq!(
        provenance["working_tree_modified_before_output"], false,
        "checked artifacts must be generated from a clean committed source tree"
    );
    let source_commit = provenance["source_commit"]
        .as_str()
        .expect("historical source commit");
    assert!(
        is_lower_hex(source_commit, 40),
        "historical source commit shape"
    );
    let files = provenance["files"]
        .as_array()
        .expect("historical source files");
    assert_eq!(files.len(), 2);
    for expected_path in [GENERATOR_SOURCE_PATH, D5_STORE_SOURCE_PATH] {
        let record = files
            .iter()
            .find(|record| record["path"] == expected_path)
            .unwrap_or_else(|| panic!("historical source record for {expected_path}"));
        assert!(
            record["byte_len"].as_u64().is_some_and(|length| length > 0),
            "historical {expected_path} byte length shape"
        );
        let sha256 = record["sha256"]
            .as_str()
            .unwrap_or_else(|| panic!("historical {expected_path} hash string"));
        assert!(
            is_lower_hex(sha256, 64),
            "historical {expected_path} hash shape"
        );
    }
}

fn audit_historical_source_bytes(manifest: &Value) {
    validate_historical_source_record(manifest);
    let provenance = &manifest["historical_source_provenance"];
    let source_commit = provenance["source_commit"]
        .as_str()
        .expect("historical source commit");
    let files = provenance["files"]
        .as_array()
        .expect("historical source files");
    for record in files {
        let path = record["path"].as_str().expect("historical source path");
        let object = format!("{source_commit}:{path}");
        let blob = Command::new("git")
            .args(["show", object.as_str()])
            .current_dir(repo_root())
            .output()
            .unwrap_or_else(|error| panic!("read historical Git blob {object}: {error}"));
        assert!(
            blob.status.success(),
            "historical Git blob is unavailable: {object}"
        );
        assert_eq!(
            record["byte_len"],
            blob.stdout.len() as u64,
            "historical {path} byte length"
        );
        assert_eq!(
            record["sha256"],
            sha256_hex(&blob.stdout),
            "historical {path} hash"
        );
    }
}

fn assert_manifest_file(manifest: &Value, path: &str, bytes: &[u8]) {
    let record = manifest["artifacts"]
        .as_array()
        .expect("manifest artifacts")
        .iter()
        .find(|record| record["path"] == path)
        .unwrap_or_else(|| panic!("manifest record for {path}"));
    assert_eq!(record["byte_len"], bytes.len() as u64, "{path} byte length");
    assert_eq!(record["sha256"], sha256_hex(bytes), "{path} hash");
}

fn file_record(path: &str, bytes: &[u8]) -> Value {
    json!({
        "byte_len": bytes.len(),
        "path": path,
        "sha256": sha256_hex(bytes)
    })
}

fn git_provenance() -> (String, bool) {
    let root = repo_root();
    let head = Command::new("git")
        .args(["rev-parse", "HEAD"])
        .current_dir(&root)
        .output()
        .expect("run git rev-parse");
    assert!(head.status.success(), "git rev-parse failed");
    let commit = String::from_utf8(head.stdout)
        .expect("Git SHA is UTF-8")
        .trim()
        .to_owned();
    let status = Command::new("git")
        .args(["status", "--porcelain"])
        .current_dir(&root)
        .output()
        .expect("run git status");
    assert!(status.status.success(), "git status failed");
    (commit, !status.stdout.is_empty())
}

fn artifact_dir() -> PathBuf {
    repo_root().join("docs/contracts/d5-preservation/canonical-transfer-bridge")
}

fn repo_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../..")
}

fn decode_base64_value(value: &Value) -> Vec<u8> {
    serde_json::from_value::<WireBytes>(value.clone())
        .expect("decode owner base64")
        .0
}

fn base64(bytes: &[u8]) -> String {
    serde_json::to_value(WireBytes(bytes.to_vec()))
        .expect("encode base64")
        .as_str()
        .expect("wire bytes serialize as string")
        .to_owned()
}

fn pretty_json(value: &Value) -> Vec<u8> {
    let mut bytes = serde_json::to_vec_pretty(value).expect("serialize generated JSON");
    bytes.push(b'\n');
    bytes
}

fn sha256_hex(bytes: &[u8]) -> String {
    hex(&Sha256::digest(bytes))
}

fn is_lower_hex(value: &str, length: usize) -> bool {
    value.len() == length
        && value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || matches!(byte, b'a'..=b'f'))
}

fn hex(bytes: &[u8]) -> String {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    let mut output = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        output.push(DIGITS[(byte >> 4) as usize] as char);
        output.push(DIGITS[(byte & 0x0f) as usize] as char);
    }
    output
}
