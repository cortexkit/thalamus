//! Magic Context dream-claim v1 vectors, generated through MC's real handler
//! routes at commit b90bb49004f8ecd0ffd88e7e84899d8c766fdbec.
//! fixtures/dream-claim-v1.json SHA-256:
//! b9a76905a460e9d99fbf9438f95a7f88c2049a523a1bd2ad2be860e829fec0f8
//! The JSON is unmodified so its upstream checksum remains reproducible. Every
//! case is rebuilt with this claimant's own request builders and its response
//! is decoded and re-rendered by the real decoder. MC's queue, attestation and
//! restart fence are upstream behaviour; the replay tests the client boundary.
use super::*;

const FIXTURE: &str = include_str!("fixtures/dream-claim-v1.json");

fn cases() -> Vec<Value> {
    let fixture: Value = serde_json::from_str(FIXTURE).unwrap();
    assert_eq!(fixture["schema"], "dream-claim-v1");
    fixture["cases"].as_array().unwrap().clone()
}

fn credential(request: &Value) -> wire::Credential {
    wire::Credential {
        entry_id: request["entry_id"].as_str().unwrap().into(),
        token: request["token"].as_str().unwrap().into(),
        child_id: request["child_id"].as_str().unwrap().into(),
        claimant_epoch: request["claimant_epoch"].as_str().unwrap().into(),
    }
}

/// Rebuilds the vector's request from parsed parts with the production builders.
fn rebuild(request: &Value) -> Value {
    let method = request["method"].as_str().unwrap();
    let short = method.strip_prefix("dream.child.").unwrap();
    match short {
        "pending" => wire::pending(),
        "claim" => wire::claim(
            request["entry_id"].as_str().unwrap(),
            request["claimant_epoch"].as_str().unwrap(),
            &serde_json::from_value(request["capabilities"].clone()).unwrap(),
        ),
        "tool" => wire::tool(
            &credential(request),
            request["call_id"].as_str().unwrap(),
            request["tool"].as_str().unwrap(),
            &request["arguments"],
        ),
        "event" => wire::event(
            &credential(request),
            request["seq"].as_u64().unwrap(),
            &serde_json::from_value(request["event"].clone()).unwrap(),
        ),
        "heartbeat" => wire::heartbeat(&credential(request)),
        "opened" => wire::opened(
            &credential(request),
            request["host_child_id"].as_str().unwrap(),
        ),
        "cleanup" => wire::cleanup(
            &credential(request),
            request["quiescent"].as_bool().unwrap(),
            request["retired"].as_bool().unwrap(),
        ),
        other => panic!("unexpected vector method {other}"),
    }
}

/// An ERROR frame arrives as MC's `{code,message}`; the vectors record its code.
fn decode(method: &str, response: &Value) -> wire::Response {
    if let Some(code) = response.get("error") {
        let frame = json!({"code":code,"message":"vector error frame"});
        return wire::decode(method, true, &serde_json::to_vec(&frame).unwrap()).unwrap();
    }
    wire::decode(method, false, &serde_json::to_vec(response).unwrap()).unwrap()
}

#[test]
fn dream_claim_v1_frozen_vectors() {
    let cases = cases();
    assert_eq!(cases.len(), 31, "the frozen vector set changed");
    for case in &cases {
        let name = case["name"].as_str().unwrap();
        let request = &case["request"];
        let method = request["method"].as_str().unwrap();
        let rebuilt = rebuild(request);
        if name == "version_refusal" {
            // This module only builds v1 requests; the case shows MC refuses v2.
            assert_eq!(request["v"], 2);
            let mut v1 = request.clone();
            v1["v"] = json!(1);
            assert_eq!(rebuilt, v1, "{name}");
        } else {
            assert_eq!(rebuilt, *request, "{name} request encoding drifted");
        }
        assert_eq!(
            serde_json::from_slice::<Value>(&wire::encode(&rebuilt).unwrap()).unwrap(),
            rebuilt,
            "{name}"
        );
        let decoded = decode(method, &case["response"]);
        assert_eq!(
            decoded.normalized(),
            case["response"],
            "{name} response did not round-trip"
        );
        match (name, &decoded) {
            ("forbidden_tool", wire::Response::Refused { refusal, .. }) => {
                assert!(refusal.is("tool_not_admitted"))
            }
            ("stale_token", wire::Response::Refused { refusal, .. }) => {
                assert!(refusal.is("stale_attempt"))
            }
            ("usage_overflow" | "usage_replay", wire::Response::Event { budget_action, .. }) => {
                assert_eq!(*budget_action, Some(wire::BudgetAction::Stop))
            }
            ("cleanup_unknown", wire::Response::Refused { refusal, .. }) => {
                assert!(refusal.is("cleanup_unknown"))
            }
            (
                "selected_attempt_claim"
                | "fresh_attempt_after_cleanup"
                | "restart_original_claim"
                | "restart_automatically_retired_replacement_claim",
                wire::Response::Claim {
                    descriptor,
                    control,
                    ..
                },
            ) => {
                // Multi-slash model IDs and qualifiers are carried unchanged.
                let model = descriptor.model.as_ref().unwrap();
                assert_eq!(model.model, "provider/model/with/slash");
                assert_eq!(model.qualifier.as_deref(), Some("high"));
                assert!(model_valid(&model.model));
                assert_eq!(descriptor.allowed_tools, ["ctx_memory"]);
                assert!(!control.start && !control.stop);
            }
            (_, wire::Response::Error(_)) => assert!(case["response"].get("error").is_some()),
            _ => {}
        }
    }
}

/// After an MC restart, MC withholds replacement work until the old child's
/// absolute deadline plus five seconds of grace. The restart cases record that
/// time, and a second restart does not move it.
#[test]
fn dream_claim_v1_restart_horizon_is_deadline_plus_grace() {
    let cases = cases();
    let find = |name: &str| cases.iter().find(|c| c["name"] == name).unwrap().clone();
    let original = find("restart_original_claim")["response"]["descriptor"]["deadline_ms"]
        .as_i64()
        .unwrap();
    for name in [
        "restart_quarantine_no_replacement",
        "second_restart_preserves_quarantine",
    ] {
        let setup = &find(name)["setup"];
        assert_eq!(
            setup["frozen_retire_at_ms"].as_i64().unwrap(),
            original + 5_000
        );
        assert_eq!(
            setup["open_refusal"],
            format!(
                "unavailable: dream_restart_quarantine_until:{}",
                original + 5_000
            )
        );
    }
    for name in [
        "restart_zombie_tool_refused",
        "restart_zombie_completion_refused",
    ] {
        let decoded = decode(
            find(name)["request"]["method"].as_str().unwrap(),
            &find(name)["response"],
        );
        assert!(
            matches!(decoded, wire::Response::Refused { refusal, .. } if refusal.is("not_found"))
        );
    }
}

/// The capability declaration this claimant actually sends. It has no file-open
/// fence, so only `ctx_memory` is offered and `filesystem_fence` is false.
#[test]
fn declared_capabilities_offer_only_ctx_memory_without_filesystem_fence() {
    let declared = serde_json::to_value(wire::Capabilities::declared()).unwrap();
    assert_eq!(
        declared,
        json!({"child_guard":true,"steps":true,"tokens":true,"stop":true,"retire":true,
            "task_tools":true,"filesystem_fence":false,"default_model":false,"tools":["ctx_memory"]})
    );
    // Apart from the capabilities, the claim this module sends equals the
    // vector's `selected_attempt_claim` request.
    let vector = cases()
        .into_iter()
        .find(|c| c["name"] == "selected_attempt_claim")
        .unwrap();
    let ours = wire::claim("<entry-1>", "epoch-1", &wire::Capabilities::declared());
    let mut expected = vector["request"].clone();
    expected["capabilities"] = declared;
    assert_eq!(ours, expected);
}

#[test]
fn decoder_refuses_unknown_descriptor_fields() {
    let vector = cases()
        .into_iter()
        .find(|c| c["name"] == "selected_attempt_claim")
        .unwrap();
    let mut response = vector["response"].clone();
    response["descriptor"]["sampling"] = json!({"temperature":1});
    assert!(wire::decode(
        "dream.child.claim",
        false,
        &serde_json::to_vec(&response).unwrap()
    )
    .is_err());
}
