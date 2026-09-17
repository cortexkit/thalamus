//! R47a DTO wire tests for `lineage_adopted_from` and golden specimen verification.
//!
//! Enforces:
//! - `lineage_adopted_from` is present ONLY on `RedeemResult::Redeemed`.
//! - Absent on wire is allowed and deserializes to `None`.
//! - Serializing `None` omits the field, maintaining exact byte parity with pre-amendment baselines.
//! - Present null is rejected by serde (`deserialize_present_option`).
//! - Present empty string is rejected by `LineageId::new`.
//! - Valid non-empty `LineageId` deserializes to `Some(LineageId)`.
//! - Unknown fields on `RedeemResult::Redeemed` are refused (`deny_unknown_fields`).
//! - `ScopeResult` is unchanged; carrying `lineage_adopted_from` on `ScopeResult` is refused.
//! - The 14 previously rejected owner responses cleanly decode through actual core.
//! - The 108 typed matrix cleanly decodes in a fully self-contained committed suite.

use sha2::{Digest, Sha256};
use thalamus_core::d5_protocol::{
    BeginResult, CapacityResult, FinishResult, LineageId, LineageRequest, LineageResponse,
    PrepareResult, PutResult, RedeemResult, ResolveResult, ScopeResult, TicketResult,
};

const COMPACT_FIXTURE_PATH: &str = "tests/fixtures/d5-r47/compact_redeem_vectors.json";

fn decode_base64(encoded: &str) -> Vec<u8> {
    fn sextet(byte: u8) -> u8 {
        match byte {
            b'A'..=b'Z' => byte - b'A',
            b'a'..=b'z' => byte - b'a' + 26,
            b'0'..=b'9' => byte - b'0' + 52,
            b'+' => 62,
            b'/' => 63,
            _ => panic!("invalid base64 character: {}", byte as char),
        }
    }
    let bytes = encoded.as_bytes();
    assert_eq!(bytes.len() % 4, 0, "base64 length must be multiple of 4");
    let mut out = Vec::new();
    for chunk in bytes.chunks(4) {
        let a = sextet(chunk[0]);
        let b = sextet(chunk[1]);
        out.push((a << 2) | (b >> 4));
        if chunk[2] != b'=' {
            let c = sextet(chunk[2]);
            out.push((b << 4) | (c >> 2));
            if chunk[3] != b'=' {
                out.push((c << 6) | sextet(chunk[3]));
            }
        }
    }
    out
}

fn sha256_hex(bytes: &[u8]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(bytes);
    let result = hasher.finalize();
    result.iter().map(|b| format!("{b:02x}")).collect()
}

fn load_compact_fixture() -> serde_json::Value {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join(COMPACT_FIXTURE_PATH);
    let bytes =
        std::fs::read(&path).unwrap_or_else(|error| panic!("read {}: {error}", path.display()));
    serde_json::from_slice(&bytes)
        .unwrap_or_else(|error| panic!("parse {}: {error}", path.display()))
}

#[test]
fn d5_r47_wire_field_retained_roundtrip() {
    let fixture = load_compact_fixture();
    let vectors = fixture["vectors"].as_array().expect("vectors array");

    // V35 and V42 have lineage_adopted_from present
    for id in ["V35", "V42"] {
        let vec = vectors
            .iter()
            .find(|v| v["id"] == id)
            .unwrap_or_else(|| panic!("vector {id} not found"));

        let expected_bytes = decode_base64(vec["expected_bytes_base64"].as_str().unwrap());
        let response: LineageResponse =
            serde_json::from_slice(&expected_bytes).expect("deserialize LineageResponse");

        let lineage_id_str = match &response {
            LineageResponse::Redeem {
                result:
                    RedeemResult::Redeemed {
                        lineage_adopted_from,
                        ..
                    },
            } => {
                assert_eq!(
                    lineage_adopted_from.as_ref(),
                    Some(&LineageId::new("33333333-4444-4555-8666-777777777777").unwrap())
                );
                lineage_adopted_from.as_ref().unwrap().as_str().to_owned()
            }
            other => panic!("expected LineageResponse::Redeem::Redeemed, got: {other:?}"),
        };

        assert_eq!(lineage_id_str, "33333333-4444-4555-8666-777777777777");

        // Roundtrip serialization
        let serialized = serde_json::to_string(&response).expect("serialize LineageResponse");
        assert!(
            serialized
                .contains("\"lineage_adopted_from\":\"33333333-4444-4555-8666-777777777777\""),
            "serialized output must retain lineage_adopted_from"
        );

        let roundtripped: LineageResponse =
            serde_json::from_str(&serialized).expect("deserialize roundtrip");
        assert_eq!(response, roundtripped);
    }
}

#[test]
fn d5_r47_wire_absent_byte_parity() {
    let fixture = load_compact_fixture();
    let vectors = fixture["vectors"].as_array().expect("vectors array");

    // V39 has lineage_adopted_from absent on wire
    let v39 = vectors
        .iter()
        .find(|v| v["id"] == "V39")
        .expect("vector V39 not found");

    let expected_bytes = decode_base64(v39["expected_bytes_base64"].as_str().unwrap());
    let baseline_sha256 = v39["core_serialization_baseline_sha256"]
        .as_str()
        .expect("core_serialization_baseline_sha256");

    let response: LineageResponse =
        serde_json::from_slice(&expected_bytes).expect("deserialize LineageResponse");

    match &response {
        LineageResponse::Redeem {
            result:
                RedeemResult::Redeemed {
                    lineage_adopted_from,
                    existing,
                    ..
                },
        } => {
            assert!(*existing, "V39 existing must be true");
            assert!(
                lineage_adopted_from.is_none(),
                "absent wire field must deserialize to None"
            );
        }
        other => panic!("expected LineageResponse::Redeem::Redeemed, got: {other:?}"),
    }

    // Exact byte parity check: serialized bytes must match pre-amendment baseline hash
    let serialized_bytes = serde_json::to_vec(&response).expect("serialize LineageResponse");
    let serialized_sha256 = sha256_hex(&serialized_bytes);
    assert_eq!(
        serialized_sha256, baseline_sha256,
        "V39 serialized bytes must match pre-amendment core baseline hash byte-for-byte"
    );

    let serialized_str = std::str::from_utf8(&serialized_bytes).unwrap();
    assert!(
        !serialized_str.contains("lineage_adopted_from"),
        "absent field must be omitted when serialized"
    );

    // Verify all legacy vectors V01-V20 deserialize cleanly and match pre-amendment baselines
    let legacy = fixture["legacy_expected_bytes"]
        .as_array()
        .expect("legacy_expected_bytes array");
    assert_eq!(legacy.len(), 20, "legacy vectors must contain 20 entries");

    for entry in legacy {
        let vid = entry["vector_id"].as_str().unwrap();
        let bytes = decode_base64(entry["bytes_base64"].as_str().unwrap());
        let expected_baseline_sha = entry["core_serialization_baseline_sha256"]
            .as_str()
            .unwrap();

        let legacy_resp: LineageResponse = serde_json::from_slice(&bytes)
            .unwrap_or_else(|err| panic!("legacy vector {vid} failed to decode: {err}"));

        let legacy_serialized = serde_json::to_vec(&legacy_resp).unwrap();
        let legacy_serialized_sha = sha256_hex(&legacy_serialized);
        assert_eq!(
            legacy_serialized_sha, expected_baseline_sha,
            "legacy response {vid} serialized bytes must match pre-amendment core baseline"
        );

        let legacy_str = std::str::from_utf8(&legacy_serialized).unwrap();
        assert!(
            !legacy_str.contains("lineage_adopted_from"),
            "legacy response {vid} must not contain lineage_adopted_from on reserialize"
        );
    }
}

#[test]
fn d5_r47_wire_null_rejected() {
    let fixture = load_compact_fixture();

    // Positive baseline: extract valid golden response from V35
    let v35 = fixture["vectors"]
        .as_array()
        .unwrap()
        .iter()
        .find(|v| v["id"] == "V35")
        .expect("V35 vector");
    let valid_bytes = decode_base64(v35["expected_bytes_base64"].as_str().unwrap());
    let mut golden_val: serde_json::Value = serde_json::from_slice(&valid_bytes).unwrap();

    // Verify positive baseline decodes cleanly
    assert!(serde_json::from_value::<LineageResponse>(golden_val.clone()).is_ok());

    // Derived mutation 1: set lineage_adopted_from to null on the response envelope
    golden_val["redeem"]["result"]["lineage_adopted_from"] = serde_json::Value::Null;
    let err_envelope = serde_json::from_value::<LineageResponse>(golden_val.clone());
    assert!(
        err_envelope.is_err(),
        "present null lineage_adopted_from in response envelope must be rejected by decoder"
    );

    // Derived mutation 2: set lineage_adopted_from to null on bare RedeemResult
    let mut golden_result = golden_val["redeem"]["result"].clone();
    golden_result["lineage_adopted_from"] = serde_json::Value::Null;
    let err_result = serde_json::from_value::<RedeemResult>(golden_result);
    assert!(
        err_result.is_err(),
        "present null lineage_adopted_from in bare RedeemResult must be rejected by decoder"
    );

    // Fixture negative vector N01
    let negative = fixture["negative_vectors"]
        .as_array()
        .expect("negative_vectors");
    let n01 = negative
        .iter()
        .find(|v| v["id"] == "N01_lineage_adopted_from_null")
        .expect("N01 vector not found");

    let bytes = decode_base64(n01["response_bytes_base64"].as_str().unwrap());
    let n01_result = serde_json::from_slice::<LineageResponse>(&bytes);
    assert!(
        n01_result.is_err(),
        "fixture N01 present null lineage_adopted_from must be rejected by decoder"
    );
}

#[test]
fn d5_r47_wire_empty_rejected() {
    let fixture = load_compact_fixture();

    // Positive baseline: extract valid golden bare result from V35
    let v35 = fixture["vectors"]
        .as_array()
        .unwrap()
        .iter()
        .find(|v| v["id"] == "V35")
        .expect("V35 vector");
    let valid_bytes = decode_base64(v35["expected_bytes_base64"].as_str().unwrap());
    let golden_val: serde_json::Value = serde_json::from_slice(&valid_bytes).unwrap();
    let mut golden_result = golden_val["redeem"]["result"].clone();

    // Verify positive baseline decodes cleanly
    assert!(serde_json::from_value::<RedeemResult>(golden_result.clone()).is_ok());

    // Derived mutation: set lineage_adopted_from to empty string
    golden_result["lineage_adopted_from"] = serde_json::Value::String("".into());
    let result = serde_json::from_value::<RedeemResult>(golden_result);
    assert!(
        result.is_err(),
        "empty string lineage_adopted_from must be rejected"
    );
    let err_msg = result.unwrap_err().to_string();
    assert!(
        err_msg.contains("invalid lineage id"),
        "error must identify invalid lineage id: {err_msg}"
    );
}

#[test]
fn d5_r47_wire_unknown_field_refused() {
    let fixture = load_compact_fixture();

    // Positive baseline: extract valid golden bare result from V35
    let v35 = fixture["vectors"]
        .as_array()
        .unwrap()
        .iter()
        .find(|v| v["id"] == "V35")
        .expect("V35 vector");
    let valid_bytes = decode_base64(v35["expected_bytes_base64"].as_str().unwrap());
    let golden_val: serde_json::Value = serde_json::from_slice(&valid_bytes).unwrap();
    let mut golden_result = golden_val["redeem"]["result"].clone();

    // Verify positive baseline decodes cleanly
    assert!(serde_json::from_value::<RedeemResult>(golden_result.clone()).is_ok());

    // Derived mutation: inject unknown field into golden RedeemResult
    golden_result["disallowed_unknown_extra"] = serde_json::Value::Bool(true);
    let result = serde_json::from_value::<RedeemResult>(golden_result);
    assert!(
        result.is_err(),
        "unknown field on RedeemResult must be refused"
    );
    let err_msg = result.unwrap_err().to_string();
    assert!(
        err_msg.contains("unknown field"),
        "error must mention unknown field: {err_msg}"
    );
}

#[test]
fn d5_r47_wire_wrong_variant_scope_result_refused() {
    // ScopeResult::Opened carrying lineage_adopted_from must be rejected by deny_unknown_fields
    let scope_opened_json = r#"{
        "kind": "OPENED",
        "incarnation": 1,
        "lineage_id": "22222222-3333-4444-8555-666666666666",
        "resolve_generation": 1,
        "created": false,
        "lineage_adopted_from": "33333333-4444-4555-8666-777777777777"
    }"#;

    let result = serde_json::from_str::<ScopeResult>(scope_opened_json);
    assert!(
        result.is_err(),
        "ScopeResult must refuse lineage_adopted_from"
    );
    let err_msg = result.unwrap_err().to_string();
    assert!(
        err_msg.contains("unknown field `lineage_adopted_from`"),
        "error must identify lineage_adopted_from as unknown field on ScopeResult: {err_msg}"
    );

    // Also on LineageResponse::Scope
    let scope_envelope_json = format!(r#"{{"scope.open":{{"result":{scope_opened_json}}}}}"#);
    let envelope_result = serde_json::from_str::<LineageResponse>(&scope_envelope_json);
    assert!(
        envelope_result.is_err(),
        "Scope response envelope must refuse lineage_adopted_from"
    );
}

#[test]
fn d5_r47_wire_14_previously_rejected_responses_decode() {
    let fixture = load_compact_fixture();
    let rejected = fixture["rejected_14_responses"]
        .as_array()
        .expect("rejected_14_responses");
    assert_eq!(
        rejected.len(),
        14,
        "must have exactly 14 previously rejected responses"
    );

    for entry in rejected {
        let label = entry["label"].as_str().unwrap();
        let kind = entry["kind"].as_str().unwrap();
        let bytes = decode_base64(entry["bytes_base64"].as_str().unwrap());

        match kind {
            "LineageResponse" => {
                let resp: LineageResponse = serde_json::from_slice(&bytes)
                    .unwrap_or_else(|err| panic!("failed to decode {label}: {err}"));
                match resp {
                    LineageResponse::Redeem {
                        result:
                            RedeemResult::Redeemed {
                                lineage_adopted_from,
                                ..
                            },
                    } => {
                        assert_eq!(
                            lineage_adopted_from.as_ref().map(|id| id.as_str()),
                            Some("33333333-4444-4555-8666-777777777777"),
                            "{label}: lineage_adopted_from must decode to expected id"
                        );
                    }
                    other => panic!("{label}: expected RedeemResult::Redeemed, got {other:?}"),
                }
            }
            "RedeemResult" => {
                let res: RedeemResult = serde_json::from_slice(&bytes)
                    .unwrap_or_else(|err| panic!("failed to decode {label}: {err}"));
                match res {
                    RedeemResult::Redeemed {
                        lineage_adopted_from,
                        ..
                    } => {
                        assert_eq!(
                            lineage_adopted_from.as_ref().map(|id| id.as_str()),
                            Some("33333333-4444-4555-8666-777777777777"),
                            "{label}: lineage_adopted_from must decode to expected id"
                        );
                    }
                    other => panic!("{label}: expected RedeemResult::Redeemed, got {other:?}"),
                }
            }
            other => panic!("unknown kind in fixture: {other}"),
        }
    }
}

fn attempt_decode(kind: &str, bytes: &[u8]) -> Result<(), String> {
    match kind {
        "LineageRequest" => serde_json::from_slice::<LineageRequest>(bytes)
            .map(|_| ())
            .map_err(|e| e.to_string()),
        "LineageResponse" => serde_json::from_slice::<LineageResponse>(bytes)
            .map(|_| ())
            .map_err(|e| e.to_string()),
        "ScopeResult" => serde_json::from_slice::<ScopeResult>(bytes)
            .map(|_| ())
            .map_err(|e| e.to_string()),
        "TicketResult" => serde_json::from_slice::<TicketResult>(bytes)
            .map(|_| ())
            .map_err(|e| e.to_string()),
        "RedeemResult" => serde_json::from_slice::<RedeemResult>(bytes)
            .map(|_| ())
            .map_err(|e| e.to_string()),
        "PrepareResult" => serde_json::from_slice::<PrepareResult>(bytes)
            .map(|_| ())
            .map_err(|e| e.to_string()),
        "ResolveResult" => serde_json::from_slice::<ResolveResult>(bytes)
            .map(|_| ())
            .map_err(|e| e.to_string()),
        "BeginResult" => serde_json::from_slice::<BeginResult>(bytes)
            .map(|_| ())
            .map_err(|e| e.to_string()),
        "PutResult" => serde_json::from_slice::<PutResult>(bytes)
            .map(|_| ())
            .map_err(|e| e.to_string()),
        "FinishResult" => serde_json::from_slice::<FinishResult>(bytes)
            .map(|_| ())
            .map_err(|e| e.to_string()),
        "CapacityResult" => serde_json::from_slice::<CapacityResult>(bytes)
            .map(|_| ())
            .map_err(|e| e.to_string()),
        other => Err(format!("unknown target kind: {other}")),
    }
}

#[test]
fn d5_r47_wire_108_typed_matrix_decodes() {
    let fixture = load_compact_fixture();
    let matrix = fixture["matrix_108"].as_array().expect("matrix_108");
    let payloads = fixture["payloads"].as_object().expect("payloads");

    assert_eq!(
        matrix.len(),
        108,
        "committed matrix must contain exactly 108 steps"
    );

    let mut decoded = 0_u32;
    let mut refused = 0_u32;

    for step in matrix {
        let label = step["label"].as_str().unwrap();
        let kind = step["kind"].as_str().unwrap();
        let payload_sha256 = step["payload_sha256"].as_str().unwrap();

        let b64 = payloads
            .get(payload_sha256)
            .unwrap_or_else(|| panic!("{label}: payload hash {payload_sha256} not in payloads"))
            .as_str()
            .unwrap();

        let bytes = decode_base64(b64);
        assert_eq!(
            sha256_hex(&bytes),
            payload_sha256,
            "{label}: decoded bytes hash mismatch"
        );

        match attempt_decode(kind, &bytes) {
            Ok(()) => decoded += 1,
            Err(err) => {
                eprintln!("ERR {label} [{kind}]: {err}");
                refused += 1;
            }
        }
    }

    // Verify negative control C11
    let c11 = &fixture["c11_control"];
    let c11_req_bytes = decode_base64(c11["request_bytes_base64"].as_str().unwrap());
    assert!(
        serde_json::from_slice::<LineageRequest>(&c11_req_bytes).is_err(),
        "C11 empty ModelId must not decode as a typed client request"
    );
    let c11_resp_bytes = decode_base64(c11["expected_response_bytes_base64"].as_str().unwrap());
    assert!(
        serde_json::from_slice::<LineageResponse>(&c11_resp_bytes).is_ok(),
        "C11 typed refusal response must decode as LineageResponse"
    );

    assert_eq!(refused, 0, "expected zero refusals across 108 typed matrix");
    assert_eq!(decoded, 108, "expected all 108 typed matrix to decode");
}
