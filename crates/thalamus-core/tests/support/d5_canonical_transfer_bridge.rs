use super::*;
use crate::d5_normalize::{normalize_provider_block, normalize_scalar_content, CanonicalBlock};
use crate::d5_protocol::{
    aggregate_projection_digest, unit_projection_digest, AggregateUnit, BlockIdentity, BlockKind,
    CarryMemberV1, CarryMemberValidationV1, CarryProjectionV1, CoverageProofV1, Digest,
    LineageEdge, ManifestV1, Mid, ProjectionDigestV1, ReceiptV1, Role, UnitKindV1, UnitRecordV1,
    WireBytes,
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
const CARRIER_OUTPUT_ENV: &str = "THALAMUS_D5_CANONICAL_CARRIER_OUTPUT";
const CARRIER_AUDIT_ENV: &str = "THALAMUS_D5_CANONICAL_CARRIER_AUDIT";
const INPUT_SHA256: &str = "3db608a76607eeac1046fe091578da07660f65285ae5445f4eff4975e09bdaa6";
const CARRIER_INPUT_SHA256: &str =
    "e67c792f2f9f7defce366356e95a8778e54c9120b8fba33dcc42ed75468ae435";
const NORMALIZATION_FIXTURE_SHA256: &str =
    "f3403a17b855d2ade6d7aa1cbd0478c56ab4fd6c94576d8489154212dbd619e2";
const MC_SOURCE_COMMIT: &str = "4f0808d347cb0841a17c0bd88571b0ce7e69cd89";
const CARRIER_MC_SOURCE_COMMIT: &str = "4c95d4c9f0cfa9a57536dd3e24d49e04bf8f7c0d";
const GENERATOR_SOURCE_PATH: &str =
    "crates/thalamus-core/tests/support/d5_canonical_transfer_bridge.rs";
const D5_STORE_SOURCE_PATH: &str = "crates/thalamus-core/src/mid/d5_store.rs";
const INPUT_BYTES: &[u8] = include_bytes!(
    "../../../../docs/contracts/d5-preservation/canonical-transfer-bridge/input-algebra.json"
);
const CARRIER_INPUT_BYTES: &[u8] = include_bytes!(
    "../../../../docs/contracts/d5-preservation/canonical-carrier-bridge/input-algebra.json"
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

#[derive(Default)]
struct CarrierGenerationStats {
    canonical_unit_digests: usize,
    checked_owner_preimages: usize,
    constructed_block_inputs: usize,
    constructed_returned_messages: usize,
    explicit_padding_blocks: usize,
    returned_view_validations: usize,
    unit_evidence_carriers: usize,
    unit_locator_controls: usize,
}

struct CanonicalCarrierCase {
    id: String,
    member: Value,
    member_presence: Value,
    owner_carrier: Value,
    owner_digest_derivation: Value,
    owner_expectation: Value,
    owner_projection: Value,
    owner_record: Value,
    row_version: u64,
    source: Value,
    validation_should_accept: bool,
}

struct ConstructedBlock {
    returned: ReturnedBlockV1,
    record: Value,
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

#[test]
fn d5_canonical_carrier_bridge_matches_checked_artifacts() {
    assert_eq!(sha256_hex(CARRIER_INPUT_BYTES), CARRIER_INPUT_SHA256);
    assert_eq!(
        sha256_hex(NORMALIZATION_FIXTURE_BYTES),
        NORMALIZATION_FIXTURE_SHA256
    );

    cross_check_independent_normalization_fixture();
    let input: Value =
        serde_json::from_slice(CARRIER_INPUT_BYTES).expect("parse copied carrier algebra");
    validate_owner_verdict_literals(&input);
    validate_locator_expected_literals(&input);
    let (carriers, stats) = build_canonical_carriers(&input);
    let carrier_bytes = pretty_json(&carriers);

    let output_provenance = std::env::var_os(CARRIER_OUTPUT_ENV).map(|output| {
        if let Some(legacy_output) = std::env::var_os(OUTPUT_ENV) {
            assert_ne!(
                PathBuf::from(&legacy_output),
                PathBuf::from(&output),
                "the carrier and frozen-view generators require separate output directories"
            );
        }
        let provenance = git_provenance();
        assert!(
            !provenance.1,
            "carrier artifact generation requires a clean committed source tree"
        );
        let output = PathBuf::from(output);
        std::fs::create_dir_all(&output)
            .unwrap_or_else(|error| panic!("create {}: {error}", output.display()));
        std::fs::write(output.join("canonical-carriers.json"), &carrier_bytes)
            .unwrap_or_else(|error| panic!("write canonical carriers: {error}"));
        provenance
    });

    let checked_carrier_path = carrier_artifact_dir().join("canonical-carriers.json");
    match std::fs::read(&checked_carrier_path) {
        Ok(checked_carriers) => assert_eq!(
            checked_carriers, carrier_bytes,
            "checked canonical carriers drifted"
        ),
        Err(error) => assert!(
            output_provenance.is_some(),
            "read {}: {error}",
            checked_carrier_path.display()
        ),
    }

    if let Some(provenance) = output_provenance {
        let manifest = build_carrier_manifest(&carrier_bytes, &stats, provenance);
        audit_carrier_historical_source_bytes(&manifest);
        let output = PathBuf::from(
            std::env::var_os(CARRIER_OUTPUT_ENV).expect("carrier output env disappeared"),
        );
        std::fs::write(output.join("manifest.json"), pretty_json(&manifest))
            .unwrap_or_else(|error| panic!("write carrier manifest: {error}"));
    }

    if checked_carrier_path.exists() {
        let manifest = validate_checked_carrier_manifest(&carrier_bytes, &stats);
        if let Some(value) = std::env::var_os(CARRIER_AUDIT_ENV) {
            assert_eq!(
                value, "1",
                "{CARRIER_AUDIT_ENV} must be exactly 1 when enabled"
            );
            audit_carrier_historical_source_bytes(&manifest);
        }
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

fn validate_locator_expected_literals(input: &Value) {
    let expected = [
        ("L01_present_reduction_own_location", "ACCEPT", None, None),
        (
            "L02_present_reduction_distinct_location",
            "REFUSE",
            Some(503),
            Some("d5_carry_proof_mismatch"),
        ),
        (
            "L03_absent_reduction_independent_location",
            "ACCEPT",
            None,
            None,
        ),
        ("L04_compartment_synthetic_head", "ACCEPT", None, None),
        (
            "L05_compartment_manifest_location",
            "REFUSE",
            Some(503),
            Some("d5_carry_proof_mismatch"),
        ),
        (
            "L06_absent_reduction_same_source_reallocated",
            "ACCEPT",
            None,
            None,
        ),
    ];
    let controls = input["unit_locator_controls"]
        .as_array()
        .expect("owner locator controls array");
    assert_eq!(controls.len(), expected.len());
    for (control, (id, outcome, status, error_code)) in controls.iter().zip(expected) {
        assert_eq!(control["id"], id);
        assert_eq!(control["expected"]["outcome"], outcome);
        assert_eq!(control["expected"]["http_status"].as_u64(), status);
        assert_eq!(control["expected"]["error_code"].as_str(), error_code);
    }
}

fn build_canonical_carriers(input: &Value) -> (Value, CarrierGenerationStats) {
    let vectors = input["vectors"].as_array().expect("owner vectors array");
    assert_eq!(vectors.len(), 10);
    let mut stats = CarrierGenerationStats::default();
    let mut generated = Vec::new();

    for vector in vectors {
        let vector_id = vector["id"].as_str().expect("vector id");
        for side in ["held_m1", "successor_m2"] {
            checked_block_derivation(vector, side, "source");
            checked_block_derivation(vector, side, "served");
            stats.checked_owner_preimages += 2;
        }

        for (position, evidence) in vector["unit_evidence"]
            .as_array()
            .expect("unit evidence array")
            .iter()
            .enumerate()
        {
            checked_unit_derivation(evidence);
            stats.checked_owner_preimages += 2;
            stats.unit_evidence_carriers += 1;
            let side = evidence["member_side"]
                .as_str()
                .expect("unit evidence member side");
            let owner_member = &vector[side];
            let case = CanonicalCarrierCase {
                id: format!("{vector_id}.unit_evidence[{position}]"),
                member: json!({
                    "identity": {
                        "index": owner_member["block"]["index"],
                        "mid": owner_member["message"]["native_mid"]
                    },
                    "ordinal": owner_member["message"]["ordinal"],
                    "role": owner_member["message"]["role"]
                }),
                member_presence: vector["member_presence"].clone(),
                owner_carrier: evidence["carrier"].clone(),
                owner_digest_derivation: evidence["digest_derivation"].clone(),
                owner_expectation: json!({
                    "classification": "owner_authored_transfer_literal_not_exercised",
                    "value": vector["expected"]
                }),
                owner_projection: evidence["projection"].clone(),
                owner_record: evidence["record"].clone(),
                row_version: evidence["row_version"].as_u64().expect("unit row version"),
                source: json!({
                    "classification": "owner_unit_evidence",
                    "member_side": side,
                    "unit_position": position,
                    "validation_scope": evidence["validation_scope"],
                    "vector_id": vector_id
                }),
                validation_should_accept: true,
            };
            generated.push(build_canonical_carrier(case, &mut stats));
        }
    }

    let controls = input["unit_locator_controls"]
        .as_array()
        .expect("owner locator controls array");
    assert_eq!(controls.len(), 6);
    for control in controls {
        checked_locator_derivation(control);
        stats.checked_owner_preimages += 1;
        stats.unit_locator_controls += 1;
        let case = CanonicalCarrierCase {
            id: control["id"].as_str().expect("control id").to_owned(),
            member: control["member"].clone(),
            member_presence: control["member_presence"].clone(),
            owner_carrier: control["carrier"].clone(),
            owner_digest_derivation: control["digest_derivation"].clone(),
            owner_expectation: json!({
                "classification": "owner_authored_locator_literal_compared_to_private_path",
                "value": control["expected"]
            }),
            owner_projection: control["projection"].clone(),
            owner_record: control["record"].clone(),
            row_version: control["row_version"]
                .as_u64()
                .expect("control row version"),
            source: json!({
                "classification": "owner_unit_locator_control",
                "control_id": control["id"]
            }),
            validation_should_accept: control["expected"]["outcome"] == "ACCEPT",
        };
        generated.push(build_canonical_carrier(case, &mut stats));
    }

    assert_eq!(stats.canonical_unit_digests, 11);
    assert_eq!(stats.checked_owner_preimages, 56);
    assert_eq!(stats.constructed_block_inputs, 15);
    assert_eq!(stats.constructed_returned_messages, 12);
    assert_eq!(stats.explicit_padding_blocks, 3);
    assert_eq!(stats.returned_view_validations, 11);
    assert_eq!(stats.unit_evidence_carriers, 5);
    assert_eq!(stats.unit_locator_controls, 6);

    (
        json!({
            "carrier_policy": {
                "canonical_bytes": "derived by normalize_provider_block from an explicit constructed standard provider text block and cross-checked by normalize_scalar_content",
                "compartment_synthetic_head": "the owner-authored constructed carrier is user-role, synthetic, and has no source ordinal",
                "nonzero_block_indexes": "every lower block index is an explicit constructed text input normalized by the same real APIs and emitted beside the locator block",
                "presence": "owner-authored CONSTRUCTED input copied literally; never inferred from manifest membership or serving-mid equality",
                "source_relation": "owner-authored constructed metadata copied and checked literally; unequal serving mids do not imply unequal source ordinals"
            },
            "claims": {
                "does_not_establish": [
                    "owner transfer verdict correctness",
                    "HTTP transport or error mapping",
                    "MC stamping or estimation",
                    "nested custody or custody transfer",
                    "production adapter behavior or authorization"
                ],
                "establishes": [
                    "byte-exact owner input handoff",
                    "normalizer-produced canonical carrier arrays with real block-index lookup",
                    "current-pass UnitRecordV1 digest validation over canonical bytes through mid::d5_store::validate_carry_pass",
                    "owner source, served, and unit-projection digest/preimage consistency",
                    "literal carrier role, ordinal, synthetic, source_relation, and explicit presence checks"
                ]
            },
            "input": {
                "byte_len": CARRIER_INPUT_BYTES.len(),
                "copied_byte_exact": true,
                "mc_source_commit": CARRIER_MC_SOURCE_COMMIT,
                "path": "input-algebra.json",
                "schema": input["schema"],
                "sha256": CARRIER_INPUT_SHA256,
                "verdict_authority": "owner-authored expected objects are copied unchanged; only locator-control outcomes are compared with this private-path carrier check"
            },
            "provenance_classes": {
                "canonical_bytes": "DERIVED_BY_THALAMUS_REAL_NORMALIZER",
                "carrier_and_presence_metadata": "OWNER_AUTHORED_CONSTRUCTED_INPUT",
                "explicit_padding_and_member_witnesses": "THALAMUS_TEST_ONLY_CONSTRUCTED_INPUT",
                "owner_expectations": "OWNER_AUTHORED_COPIED_LITERAL"
            },
            "schema": "thalamus.d5.canonical-carrier-bridge.v1",
            "unit_carriers": generated
        }),
        stats,
    )
}

fn checked_locator_derivation(control: &Value) -> Vec<u8> {
    assert_eq!(
        control["record"]["locator"], control["projection"]["locator"],
        "{} owner control locator",
        control["id"]
    );
    let bytes = decode_base64_value(&control["projection"]["bytes_base64"]);
    let preimage = unit_projection_preimage(
        "mc.d5.unit-projection.v1",
        1,
        control["record"]["unit"]
            .as_str()
            .expect("control unit key"),
        control["row_version"]
            .as_u64()
            .expect("control row version"),
        &bytes,
    );
    assert_eq!(control["digest_derivation"]["preimage_hex"], hex(&preimage));
    assert_eq!(
        control["digest_derivation"]["sha256"],
        sha256_hex(&preimage)
    );
    assert_eq!(
        control["record"]["sha256"],
        control["digest_derivation"]["sha256"]
    );
    bytes
}

fn build_canonical_carrier(
    case: CanonicalCarrierCase,
    stats: &mut CarrierGenerationStats,
) -> Value {
    assert_eq!(case.member_presence["input_class"], "CONSTRUCTED");
    assert!(matches!(
        case.member_presence["state"].as_str(),
        Some("present" | "absent")
    ));
    assert_declared_carrier_relation(&case);

    let owner_bytes = decode_base64_value(&case.owner_projection["bytes_base64"]);
    let locator = &case.owner_record["locator"];
    assert_eq!(locator, &case.owner_projection["locator"]);
    let locator_index = locator["index"].as_u64().expect("unit locator index");
    let (carrier_view, carrier_record, canonical_bytes) = constructed_carrier_message(
        &case.id,
        &case.owner_carrier,
        locator_index,
        &owner_bytes,
        stats,
    );

    let mut returned = Vec::new();
    let mut returned_records = Vec::new();
    let present = case.member_presence["state"] == "present";
    if present && case.owner_carrier["mid"] != case.member["identity"]["mid"] {
        let (member_view, member_record) =
            constructed_present_member_message(&case, &owner_bytes, stats);
        returned.push(member_view);
        returned_records.push(member_record);
    }
    returned.push(carrier_view);
    returned_records.push(carrier_record);
    for (position, record) in returned_records.iter_mut().enumerate() {
        record["enumerated_position"] = json!(position);
    }
    stats.constructed_returned_messages += returned.len();

    let mut unit: UnitRecordV1 = serde_json::from_value(case.owner_record.clone())
        .unwrap_or_else(|error| panic!("{} owner unit record: {error}", case.id));
    let canonical_preimage = unit_projection_preimage(
        "mc.d5.unit-projection.v1",
        1,
        unit.unit.as_str(),
        case.row_version,
        &canonical_bytes,
    );
    let canonical_digest =
        unit_projection_digest(unit.unit.as_str(), case.row_version, &canonical_bytes);
    assert_eq!(canonical_digest.as_str(), sha256_hex(&canonical_preimage));
    unit.sha256 = canonical_digest.clone();
    stats.canonical_unit_digests += 1;
    let aggregate_digest = aggregate_projection_digest(
        case.row_version,
        &[AggregateUnit {
            unit: unit.unit.as_str(),
            kind: &unit.kind,
            coverage: &unit.coverage,
            bytes: &canonical_bytes,
        }],
    );

    let result =
        validate_canonical_unit_through_current_pass(&case, &unit, &canonical_bytes, &returned);
    let (actual_result, first_rejection_boundary) = match result {
        Ok(false) if case.validation_should_accept => ("accepted", Value::Null),
        Ok(false) => panic!("{} unexpectedly passed its refusal control", case.id),
        Ok(true) => panic!("{} unexpectedly discharged custody", case.id),
        Err(D5StoreError::SealMaterialMismatch) if !case.validation_should_accept => {
            let boundary = match case.id.as_str() {
                "L02_present_reduction_distinct_location" => {
                    "projected_member_validation.present_member_position_must_equal_unit_position"
                }
                "L05_compartment_manifest_location" => {
                    "returned_identity.synthetic_carrier_cannot_claim_a_manifest_mid"
                }
                _ => panic!("{} has no declared refusal boundary", case.id),
            };
            ("refused_seal_material_mismatch", json!(boundary))
        }
        Err(error) => panic!("{} current-pass validation: {error}", case.id),
    };
    stats.returned_view_validations += 1;

    json!({
        "canonical_unit": {
            "aggregate_projection_sha256": aggregate_digest,
            "bytes_base64": base64(&canonical_bytes),
            "byte_len": canonical_bytes.len(),
            "digest_derivation": {
                "encoding_version": 1,
                "preimage_hex": hex(&canonical_preimage),
                "sha256": canonical_digest,
                "tag": "mc.d5.unit-projection.v1"
            },
            "record": unit,
            "row_version": case.row_version,
            "utf8": std::str::from_utf8(&canonical_bytes)
                .expect("canonical unit bytes are UTF-8")
        },
        "constructed_returned_array": {
            "captured_traffic": false,
            "classification": "constructed_test_carrier",
            "messages": returned_records
        },
        "id": case.id,
        "owner_inputs": {
            "carrier": case.owner_carrier,
            "digest_derivation": case.owner_digest_derivation,
            "expectation": case.owner_expectation,
            "member": case.member,
            "member_presence": case.member_presence,
            "projection": case.owner_projection,
            "record": case.owner_record
        },
        "source": case.source,
        "validation": {
            "actual_result": actual_result,
            "canonical_unit_digest_checked_by_real_core_api": "unit_projection_digest",
            "custody_transfer_exercised": false,
            "first_rejection_boundary": first_rejection_boundary,
            "http_transport_exercised": false,
            "path": "mid::d5_store::validate_carry_pass",
            "returned_view_type": "thalamus_core::d5_returned::ReturnedMessageViewV1"
        }
    })
}

fn assert_declared_carrier_relation(case: &CanonicalCarrierCase) {
    let carrier = &case.owner_carrier;
    let member = &case.member;
    assert_eq!(carrier["input_class"], "CONSTRUCTED", "{}", case.id);
    assert_eq!(
        carrier["mid"], case.owner_record["locator"]["mid"],
        "{} carrier names locator",
        case.id
    );
    let carrier_ordinal = carrier["ordinal"].as_u64();
    let member_ordinal = member["ordinal"].as_u64().expect("member ordinal");
    let carrier_mid = carrier["mid"].as_str().expect("carrier mid");
    let member_mid = member["identity"]["mid"].as_str().expect("member mid");
    let carrier_role = carrier["role"].as_str().expect("carrier role");
    let member_role = member["role"].as_str().expect("member role");
    let synthetic = carrier["synthetic"].as_bool().expect("synthetic literal");

    match carrier["source_relation"]
        .as_str()
        .expect("carrier source relation")
    {
        "same_message" => {
            assert_eq!(carrier_mid, member_mid, "{}", case.id);
            assert_eq!(carrier_role, member_role, "{}", case.id);
            assert_eq!(carrier_ordinal, Some(member_ordinal), "{}", case.id);
            assert!(!synthetic, "{}", case.id);
        }
        "same_source_reallocated" => {
            assert_ne!(carrier_mid, member_mid, "{}", case.id);
            assert_eq!(carrier_role, member_role, "{}", case.id);
            assert_eq!(carrier_ordinal, Some(member_ordinal), "{}", case.id);
            assert!(!synthetic, "{}", case.id);
        }
        "independent_source" => {
            assert_ne!(carrier_mid, member_mid, "{}", case.id);
            assert_ne!(carrier_ordinal, Some(member_ordinal), "{}", case.id);
            assert!(!synthetic, "{}", case.id);
            assert!(
                carrier["carrier_note"]
                    .as_str()
                    .is_some_and(|note| !note.trim().is_empty()),
                "{} independent source must be explained",
                case.id
            );
        }
        "synthetic_head" => {
            assert_eq!(carrier_role, "user", "{}", case.id);
            assert_eq!(carrier_ordinal, None, "{}", case.id);
            assert!(synthetic, "{}", case.id);
        }
        relation => panic!("{} unknown source relation {relation}", case.id),
    }
}

fn constructed_carrier_message(
    case_id: &str,
    carrier: &Value,
    locator_index: u64,
    owner_bytes: &[u8],
    stats: &mut CarrierGenerationStats,
) -> (ReturnedMessageViewV1, Value, Vec<u8>) {
    let role = carrier["role"].as_str().expect("carrier role");
    let mut blocks = Vec::new();
    let mut records = Vec::new();
    let mut canonical_bytes = None;
    for index in 0..=locator_index {
        let (purpose, payload_origin, input) = if index == locator_index {
            (
                "unit_projection_locator",
                "owner_projection_bytes",
                owner_bytes.to_vec(),
            )
        } else {
            stats.explicit_padding_blocks += 1;
            (
                "dense_index_padding",
                "thalamus_test_only_explicit_padding",
                format!("{case_id}: explicit constructed padding block {index}\n").into_bytes(),
            )
        };
        let normalized =
            normalize_constructed_block(case_id, role, index, purpose, payload_origin, &input);
        stats.constructed_block_inputs += 1;
        if index == locator_index {
            canonical_bytes = Some(normalized.returned.bytes.clone());
        }
        blocks.push(normalized.returned);
        records.push(normalized.record);
    }
    let view = ReturnedMessageViewV1 {
        harness_id: Some(
            serde_json::from_value::<Mid>(carrier["mid"].clone()).expect("carrier mid value"),
        ),
        ordinal: serde_json::from_value(carrier["ordinal"].clone()).expect("carrier ordinal value"),
        synthetic: carrier["synthetic"]
            .as_bool()
            .expect("carrier synthetic value"),
        role: serde_json::from_value(carrier["role"].clone()).expect("carrier role value"),
        blocks,
    };
    let record = json!({
        "blocks": records,
        "carrier_metadata": carrier,
        "enumerated_position": null,
        "view": returned_view_json(&view)
    });
    (
        view,
        record,
        canonical_bytes.expect("locator block canonical bytes"),
    )
}

fn constructed_present_member_message(
    case: &CanonicalCarrierCase,
    owner_bytes: &[u8],
    stats: &mut CarrierGenerationStats,
) -> (ReturnedMessageViewV1, Value) {
    let member_index = case.member["identity"]["index"]
        .as_u64()
        .expect("member block index");
    let role = case.member["role"].as_str().expect("member role");
    let mut blocks = Vec::new();
    let mut records = Vec::new();
    for index in 0..=member_index {
        let (purpose, payload_origin, input) = if index == member_index {
            (
                "present_member_coherence_witness",
                "owner_projection_bytes_reused_as_explicit_constructed_input",
                owner_bytes.to_vec(),
            )
        } else {
            stats.explicit_padding_blocks += 1;
            (
                "dense_index_padding",
                "thalamus_test_only_explicit_padding",
                format!(
                    "{}: explicit constructed present-member padding block {index}\n",
                    case.id
                )
                .into_bytes(),
            )
        };
        let normalized =
            normalize_constructed_block(&case.id, role, index, purpose, payload_origin, &input);
        stats.constructed_block_inputs += 1;
        blocks.push(normalized.returned);
        records.push(normalized.record);
    }
    let view = ReturnedMessageViewV1 {
        harness_id: Some(
            serde_json::from_value::<Mid>(case.member["identity"]["mid"].clone())
                .expect("member mid value"),
        ),
        ordinal: Some(
            case.member["ordinal"]
                .as_u64()
                .expect("member ordinal value"),
        ),
        synthetic: false,
        role: serde_json::from_value(case.member["role"].clone()).expect("member role value"),
        blocks,
    };
    let record = json!({
        "blocks": records,
        "carrier_metadata": {
            "input_class": "CONSTRUCTED",
            "mid": case.member["identity"]["mid"],
            "ordinal": case.member["ordinal"],
            "role": case.member["role"],
            "source_relation": "present_member_coherence_witness",
            "synthetic": false
        },
        "enumerated_position": null,
        "view": returned_view_json(&view)
    });
    (view, record)
}

fn normalize_constructed_block(
    case_id: &str,
    role: &str,
    index: u64,
    purpose: &str,
    payload_origin: &str,
    input: &[u8],
) -> ConstructedBlock {
    let text = std::str::from_utf8(input)
        .unwrap_or_else(|error| panic!("{case_id} block {index} input is not UTF-8: {error}"));
    let encoded_text = serde_json::to_string(text).expect("encode constructed carrier text");
    let provider_json = format!(r#"{{"type":"text","text":{encoded_text}}}"#);
    let raw = RawValue::from_string(provider_json.clone()).expect("valid constructed text block");
    let provider = normalize_provider_block(role, &raw)
        .unwrap_or_else(|error| panic!("{case_id} block {index} normalize: {error}"));
    let scalar = normalize_scalar_content(text);
    assert_eq!(provider.kind, BlockKind::Text, "{case_id} block {index}");
    assert_eq!(provider.kind, scalar.kind, "{case_id} block {index}");
    assert_eq!(provider.bytes, scalar.bytes, "{case_id} block {index}");

    ConstructedBlock {
        returned: ReturnedBlockV1 {
            index,
            kind: provider.kind.clone(),
            bytes: provider.bytes.clone(),
        },
        record: json!({
            "index": index,
            "input": {
                "captured_traffic": false,
                "classification": "CONSTRUCTED",
                "payload_origin": payload_origin,
                "provider_block_bytes_base64": base64(provider_json.as_bytes()),
                "provider_block_utf8": provider_json,
                "purpose": purpose,
                "text_bytes_base64": base64(input),
                "text_utf8": text
            },
            "normalization": {
                "api": "normalize_provider_block",
                "bytes_base64": base64(&provider.bytes),
                "byte_len": provider.bytes.len(),
                "cross_check_api": "normalize_scalar_content",
                "kind": provider.kind,
                "raw_untagged_sha256": sha256_hex(&provider.bytes),
                "utf8": std::str::from_utf8(&provider.bytes)
                    .expect("canonical carrier block is UTF-8")
            }
        }),
    }
}

fn validate_canonical_unit_through_current_pass(
    case: &CanonicalCarrierCase,
    unit: &UnitRecordV1,
    canonical_bytes: &[u8],
    returned: &[ReturnedMessageViewV1],
) -> Result<bool, D5StoreError> {
    let (mut receipt, edge) = validation_receipt();
    let predecessor_identity: BlockIdentity = serde_json::from_value(json!({
        "index": case.member["identity"]["index"],
        "mid": format!("constructed-source-{}", case.id),
        "ordinal": case.member["ordinal"]
    }))
    .unwrap_or_else(|error| panic!("{} constructed predecessor identity: {error}", case.id));
    let material_digest = domain_digest("mc.d5.block.served.v1", canonical_bytes);
    let manifest: ManifestV1 = serde_json::from_value(json!({
        "encoding_version": 1,
        "messages": [{
            "blocks": [{
                "applied_unit": unit.unit,
                "index": case.member["identity"]["index"],
                "kind": "text",
                "predecessor_identity": predecessor_identity,
                "provenance": {
                    "attempt_id": format!("constructed-carrier-{}", case.id),
                    "kind": "native",
                    "message_position": case.member["ordinal"],
                    "predecessor_key": "canonical-carrier-bridge"
                },
                "served": {
                    "len": canonical_bytes.len(),
                    "sha256": material_digest
                },
                "source": {
                    "len": canonical_bytes.len(),
                    "sha256": domain_digest("mc.d5.block.source.v1", canonical_bytes)
                },
                "tool_links": []
            }],
            "native_mid": case.member["identity"]["mid"],
            "native_position": case.member["ordinal"],
            "ordinal": case.member["ordinal"],
            "role": case.member["role"]
        }],
        "normalization_version": 1,
        "schema_version": 1
    }))
    .unwrap_or_else(|error| panic!("{} construct validation manifest: {error}", case.id));
    receipt.manifest = Some(manifest);
    receipt
        .refs
        .as_mut()
        .expect("validation refs")
        .manifest_digest = manifest_digest(receipt.manifest.as_ref().expect("validation manifest"));
    let refs = receipt.refs.as_ref().expect("validation refs");
    let is_compartment = matches!(unit.kind, UnitKindV1::Compartment { .. });
    let member_validation = if is_compartment {
        CarryMemberValidationV1::Frozen {
            served_sha256: material_digest,
        }
    } else {
        CarryMemberValidationV1::Projected {
            sha256: unit.sha256.clone(),
            unit: unit.unit.clone(),
            row_version: case.row_version,
        }
    };
    let coverage_identity = is_compartment.then(|| predecessor_identity.clone());
    let coverage_proof = if is_compartment {
        vec![CoverageProofV1::RealCompartment {
            covered: vec![predecessor_identity.clone()],
            unit: unit.unit.clone(),
        }]
    } else {
        vec![CoverageProofV1::ReceiptBacked {
            covered: vec![predecessor_identity.clone()],
        }]
    };
    let aggregate_digest = aggregate_projection_digest(
        case.row_version,
        &[AggregateUnit {
            unit: unit.unit.as_str(),
            kind: &unit.kind,
            coverage: &unit.coverage,
            bytes: canonical_bytes,
        }],
    );
    let proof = CarryProjectionV1 {
        schema_version: 1,
        receipt_id: receipt.receipt_id.clone(),
        archive_id: refs.archive_id.clone(),
        manifest_digest: refs.manifest_digest.clone(),
        row_version: case.row_version,
        coverage_identity,
        native_continuation_identity: edge.native_continuation_identity.clone(),
        members: vec![CarryMemberV1 {
            identity: predecessor_identity,
            validation: member_validation,
        }],
        projection_digest: ProjectionDigestV1 {
            sha256: aggregate_digest,
            row_version: case.row_version,
            units: vec![unit.clone()],
        },
        coverage_proof,
    };
    let connection = Connection::open_in_memory().expect("open carrier validation connection");
    validate_carry_pass(
        &connection,
        &receipt,
        &edge,
        None,
        &proof,
        returned,
        is_compartment.then_some(unit.coverage.end),
    )
}

fn build_carrier_manifest(
    carrier_bytes: &[u8],
    stats: &CarrierGenerationStats,
    provenance: (String, bool),
) -> Value {
    let readme =
        std::fs::read(carrier_artifact_dir().join("README.md")).expect("read carrier README");
    let historical_sources = [GENERATOR_SOURCE_PATH, D5_STORE_SOURCE_PATH].map(|path| {
        let bytes = std::fs::read(repo_root().join(path))
            .unwrap_or_else(|error| panic!("read historical source {path}: {error}"));
        file_record(path, &bytes)
    });
    json!({
        "artifacts": [
            file_record("input-algebra.json", CARRIER_INPUT_BYTES),
            file_record("canonical-carriers.json", carrier_bytes),
            file_record("README.md", &readme)
        ],
        "historical_source_provenance": {
            "classification": "historical_generation_provenance",
            "default_check": "record schema only; no Git command or historical object access",
            "explicit_audit_environment": CARRIER_AUDIT_ENV,
            "files": historical_sources,
            "source_byte_verification": "Generation and the explicit audit check these hashes against Git blobs at source_commit. The default conformance test does not claim to validate historical bytes.",
            "source_commit": provenance.0,
            "working_tree_modified_before_output": provenance.1
        },
        "independent_cross_check": {
            "canonical_json_and_numeric_vectors": 31,
            "decoded_boundary_vectors": 18,
            "disagreements": [],
            "path": "docs/contracts/d5-preservation/855193ccd/canonical-json-vectors-compact-v1.json",
            "sha256": NORMALIZATION_FIXTURE_SHA256
        },
        "schema": "thalamus.d5.canonical-carrier-bridge-manifest.v1",
        "source": {
            "authorized_read_only_path": "/Users/sampleuser/.local/share/cortexkit/thalamus/verification/carrier-check-4c95d4/tests/fixtures/d5-specimen/d5-inherited-transfer-vectors-v1.json",
            "copied_as": "input-algebra.json",
            "copy_was_byte_exact": true,
            "mc_commit": CARRIER_MC_SOURCE_COMMIT,
            "sha256": CARRIER_INPUT_SHA256
        },
        "verification_scope": carrier_verification_scope(stats),
        "verification_status": {
            "custody_transfer_exercised": false,
            "historical_source_audit_environment": CARRIER_AUDIT_ENV,
            "historical_source_bytes_verified_by_default": false,
            "http_transport_exercised": false,
            "mc_runtime_dependency": false,
            "no_production_behavior_api_or_schema_change": true,
            "normal_test_requires_environment": false,
            "normal_test_requires_git_history": false,
            "output_requires_explicit_environment": CARRIER_OUTPUT_ENV,
            "owner_transfer_predicate_exercised": false
        }
    })
}

fn carrier_verification_scope(stats: &CarrierGenerationStats) -> Value {
    json!({
        "canonical_unit_digests": stats.canonical_unit_digests,
        "checked_owner_preimages": stats.checked_owner_preimages,
        "constructed_block_inputs": stats.constructed_block_inputs,
        "constructed_returned_messages": stats.constructed_returned_messages,
        "explicit_padding_blocks": stats.explicit_padding_blocks,
        "independent_normalization_vectors": {
            "canonical_json_and_numeric": 31,
            "decoded_boundary": 18
        },
        "owner_expected_literals": 16,
        "returned_view_validations": stats.returned_view_validations,
        "test": "d5_canonical_carrier_bridge_matches_checked_artifacts",
        "unit_evidence_carriers": stats.unit_evidence_carriers,
        "unit_locator_controls": stats.unit_locator_controls
    })
}

fn validate_checked_carrier_manifest(
    carrier_bytes: &[u8],
    stats: &CarrierGenerationStats,
) -> Value {
    let path = carrier_artifact_dir().join("manifest.json");
    let bytes =
        std::fs::read(&path).unwrap_or_else(|error| panic!("read {}: {error}", path.display()));
    let manifest: Value = serde_json::from_slice(&bytes).expect("parse carrier bridge manifest");
    assert_eq!(
        manifest["schema"],
        "thalamus.d5.canonical-carrier-bridge-manifest.v1"
    );
    assert_eq!(manifest["source"]["sha256"], CARRIER_INPUT_SHA256);
    assert_eq!(manifest["source"]["mc_commit"], CARRIER_MC_SOURCE_COMMIT);
    assert_eq!(manifest["source"]["copy_was_byte_exact"], true);
    assert_eq!(
        manifest["independent_cross_check"]["sha256"],
        NORMALIZATION_FIXTURE_SHA256
    );
    assert_eq!(
        manifest["independent_cross_check"]["disagreements"],
        json!([])
    );
    validate_carrier_historical_source_record(&manifest);
    assert_eq!(
        manifest["verification_scope"],
        carrier_verification_scope(stats)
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
        CARRIER_AUDIT_ENV
    );
    assert_manifest_file(&manifest, "input-algebra.json", CARRIER_INPUT_BYTES);
    assert_manifest_file(&manifest, "canonical-carriers.json", carrier_bytes);
    let readme =
        std::fs::read(carrier_artifact_dir().join("README.md")).expect("read carrier README");
    assert_manifest_file(&manifest, "README.md", &readme);
    manifest
}

fn validate_carrier_historical_source_record(manifest: &Value) {
    let provenance = &manifest["historical_source_provenance"];
    assert_eq!(
        provenance["classification"],
        "historical_generation_provenance"
    );
    assert_eq!(
        provenance["default_check"],
        "record schema only; no Git command or historical object access"
    );
    assert_eq!(provenance["explicit_audit_environment"], CARRIER_AUDIT_ENV);
    assert_eq!(
        provenance["source_byte_verification"],
        "Generation and the explicit audit check these hashes against Git blobs at source_commit. The default conformance test does not claim to validate historical bytes."
    );
    assert_eq!(
        provenance["working_tree_modified_before_output"], false,
        "checked carrier artifacts must be generated from a clean committed source tree"
    );
    let source_commit = provenance["source_commit"]
        .as_str()
        .expect("carrier historical source commit");
    assert!(
        is_lower_hex(source_commit, 40),
        "carrier historical source commit shape"
    );
    let files = provenance["files"]
        .as_array()
        .expect("carrier historical source files");
    assert_eq!(files.len(), 2);
    for expected_path in [GENERATOR_SOURCE_PATH, D5_STORE_SOURCE_PATH] {
        let record = files
            .iter()
            .find(|record| record["path"] == expected_path)
            .unwrap_or_else(|| panic!("carrier historical source record for {expected_path}"));
        assert!(
            record["byte_len"].as_u64().is_some_and(|length| length > 0),
            "carrier historical {expected_path} byte length shape"
        );
        let sha256 = record["sha256"]
            .as_str()
            .unwrap_or_else(|| panic!("carrier historical {expected_path} hash string"));
        assert!(
            is_lower_hex(sha256, 64),
            "carrier historical {expected_path} hash shape"
        );
    }
}

fn audit_carrier_historical_source_bytes(manifest: &Value) {
    validate_carrier_historical_source_record(manifest);
    let provenance = &manifest["historical_source_provenance"];
    let source_commit = provenance["source_commit"]
        .as_str()
        .expect("carrier historical source commit");
    let files = provenance["files"]
        .as_array()
        .expect("carrier historical source files");
    for record in files {
        let path = record["path"]
            .as_str()
            .expect("carrier historical source path");
        let object = format!("{source_commit}:{path}");
        let blob = Command::new("git")
            .args(["show", object.as_str()])
            .current_dir(repo_root())
            .output()
            .unwrap_or_else(|error| panic!("read carrier historical Git blob {object}: {error}"));
        assert!(
            blob.status.success(),
            "carrier historical Git blob is unavailable: {object}"
        );
        assert_eq!(
            record["byte_len"],
            blob.stdout.len() as u64,
            "carrier historical {path} byte length"
        );
        assert_eq!(
            record["sha256"],
            sha256_hex(&blob.stdout),
            "carrier historical {path} hash"
        );
    }
}

fn carrier_artifact_dir() -> PathBuf {
    repo_root().join("docs/contracts/d5-preservation/canonical-carrier-bridge")
}
