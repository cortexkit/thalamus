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

/// Magic Context's dream-ownership v1 vector, unmodified from MC commit
/// 3d4c3dbdd1429282bd9c2b4047684d618c148e21
/// (`packages/plugin/src/hooks/magic-context/host-runner/conformance/vectors/`).
/// MC replays it through the rules that decide which dream tasks it publishes
/// to a claimant; here its claimants are rebuilt
/// with this module's request builder and its answer is decoded and re-rendered
/// by the module's decoder.
const OWNERSHIP_FIXTURE: &str = include_str!("fixtures/dream-ownership-v1.json");
const OWNERSHIP_SHA256: &str = "6ffb675f8e72addcc391dd79756499081f592211a64fc66ac8efb2807c335624";

fn ownership_vector() -> Value {
    use sha2::Digest;
    let digest = sha2::Sha256::digest(OWNERSHIP_FIXTURE.as_bytes());
    let hex: String = digest.iter().map(|b| format!("{b:02x}")).collect();
    assert_eq!(hex, OWNERSHIP_SHA256, "the pinned ownership vector changed");
    serde_json::from_str(OWNERSHIP_FIXTURE).unwrap()
}

/// The vector names each claimant's route harness beside what it declares; MC
/// takes the harness from the attested route, so it is not part of the request.
fn declared_part(claimant: &Value) -> Value {
    let mut declared = claimant.clone();
    declared.as_object_mut().unwrap().remove("harness");
    declared
}

#[test]
fn dream_ownership_v1_vector_replays_through_encode_and_decode() {
    let vector = ownership_vector();
    let claimants = vector["claimants"].as_object().unwrap();
    assert_eq!(claimants.len(), 2, "the pinned claimant set changed");
    for (name, claimant) in claimants {
        let declared = declared_part(claimant);
        let parsed: wire::Claimant = serde_json::from_value(declared.clone()).unwrap();
        let request = wire::ownership(Some(&parsed));
        assert_eq!(
            request,
            json!({"method":"dream.ownership","v":1,"claimant":declared}),
            "{name} declaration encoding drifted"
        );
        assert_eq!(
            serde_json::from_slice::<Value>(&wire::encode(&request).unwrap()).unwrap(),
            request
        );
    }
    // The module's own declaration equals the vector's `fenceless` claimant: the
    // OpenCode claimant without default-model support.
    assert_eq!(claimants["fenceless"]["harness"], "opencode");
    assert_eq!(
        serde_json::to_value(wire::Claimant::declared()).unwrap(),
        declared_part(&claimants["fenceless"])
    );
    assert_eq!(
        wire::ownership(None),
        json!({"method":"dream.ownership","v":1,"claimant":null})
    );

    let answer = &vector["answer_example"];
    let decoded = wire::decode(
        wire::OWNERSHIP_METHOD,
        false,
        &serde_json::to_vec(answer).unwrap(),
    )
    .unwrap();
    assert_eq!(decoded.normalized(), *answer, "answer did not round-trip");
    let wire::Response::Ownership(ownership) = decoded else {
        panic!("answer decoded as {decoded:?}");
    };
    assert!(ownership.ok && ownership.activated && ownership.claimant_declared);
    assert_eq!(
        json!(ownership.published),
        vector["expected"]["fenceless"]["with_models"]
    );
    let withheld: serde_json::Map<String, Value> = ownership
        .withheld
        .iter()
        .map(|w| (w.task.clone(), json!(w.reason)))
        .collect();
    assert_eq!(
        Value::Object(withheld),
        vector["withheld_with_models"]["fenceless"]
    );
    // Unknown answer fields are refused, as for every other MC answer.
    let mut extended = answer.clone();
    extended["owner"] = json!("someone");
    assert!(wire::decode(
        wire::OWNERSHIP_METHOD,
        false,
        &serde_json::to_vec(&extended).unwrap()
    )
    .is_err());
}

/// MC publishes file-reading tasks only to a claimant declaring a filesystem
/// fence. This claimant has none, so it never declares one, never offers a
/// file or search tool and never names an agent whose child reads files.
#[test]
fn declared_ownership_never_offers_file_read() {
    let request = wire::ownership(Some(&wire::Claimant::declared()));
    let claimant = &request["claimant"];
    assert_eq!(claimant["capabilities"]["filesystem_fence"], false);
    assert_eq!(claimant["capabilities"]["default_model"], false);
    assert_eq!(claimant["capabilities"]["tools"], json!(["ctx_memory"]));
    for (agent, tools) in claimant["agents"].as_object().unwrap() {
        for tool in tools.as_array().unwrap() {
            assert!(
                wire::SUPPORTED_TOOLS.contains(&tool.as_str().unwrap()),
                "{agent} declares {tool}"
            );
        }
    }
    for reader in [
        "dreamer-memory-mapper",
        "dreamer-docs",
        "dreamer-primer-investigator",
        "dreamer-retrospective",
    ] {
        assert!(
            claimant["agents"].get(reader).is_none(),
            "{reader} declared"
        );
    }
}
