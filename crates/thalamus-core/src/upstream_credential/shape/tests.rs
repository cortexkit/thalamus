use std::sync::Arc;

use async_trait::async_trait;
use hyper::{header::HeaderName, header::HeaderValue, HeaderMap};
use serde_json::{json, Value};

use super::*;
use crate::upstream_credential::{
    headers, AccountCandidate, AccountRouter, AttemptReport, AuthFailureReport, Clock,
    CredentialLease, CredentialProvider, InstanceRegistry, MemoryInstanceRegistry, OutboundRequest,
    RegistryServices, RequestPlan, SecretBytes,
};

const FIXTURES: [&str; 8] = [
    include_str!("../../../tests/fixtures/cc-credential/request-01.json"),
    include_str!("../../../tests/fixtures/cc-credential/request-02.json"),
    include_str!("../../../tests/fixtures/cc-credential/request-03.json"),
    include_str!("../../../tests/fixtures/cc-credential/request-04.json"),
    include_str!("../../../tests/fixtures/cc-credential/request-05.json"),
    include_str!("../../../tests/fixtures/cc-credential/request-06.json"),
    include_str!("../../../tests/fixtures/cc-credential/request-07.json"),
    include_str!("../../../tests/fixtures/cc-credential/request-01-consolidated.json"),
];

fn fixture() -> Value {
    serde_json::from_str::<Value>(FIXTURES[0]).unwrap()["body"].clone()
}

fn validate(body: &Value) -> Result<(), CredentialError> {
    VerifiedNativeShape.validate(AuthKind::AnthropicOAuth, &serde_json::to_vec(body).unwrap())
}

fn refused(body: &Value) {
    assert_eq!(validate(body), Err(CredentialError::UnverifiedNativeShape));
    assert_eq!(CredentialError::UnverifiedNativeShape.http_status(), 503);
}

#[test]
fn every_recorded_native_fixture_validates() {
    for fixture in FIXTURES {
        let request: Value = serde_json::from_str(fixture).unwrap();
        assert_eq!(validate(&request["body"]), Ok(()));
    }
}

#[test]
fn identity_moved_altered_or_missing_is_refused() {
    let mut moved = fixture();
    moved["system"].as_array_mut().unwrap().swap(1, 2);
    refused(&moved);
    let mut altered = fixture();
    altered["system"][1]["text"] = json!("You are a Claude agent, built on a foreign SDK.");
    refused(&altered);
    let mut missing = fixture();
    missing["system"].as_array_mut().unwrap().remove(1);
    refused(&missing);
}

#[test]
fn identity_substring_is_not_native_identity() {
    for text in [
        format!("foreign preface {SDK_IDENTITY}"),
        format!("{SDK_IDENTITY}\nforeign suffix"),
    ] {
        let mut body = fixture();
        body["system"][1]["text"] = json!(text);
        refused(&body);
    }
}

#[test]
fn missing_billing_block_is_refused() {
    let mut body = fixture();
    body["system"].as_array_mut().unwrap().remove(0);
    refused(&body);
}

#[test]
fn foreign_block_ahead_of_identity_is_refused() {
    for position in [0, 1] {
        let mut body = fixture();
        body["system"]
            .as_array_mut()
            .unwrap()
            .insert(position, json!({"type": "text", "text": "foreign prompt"}));
        refused(&body);
    }
}

#[test]
fn only_fixture_verified_block_structure_is_accepted() {
    let mut body = fixture();
    body["system"][0]["cache_control"] = json!({"type": "ephemeral"});
    refused(&body);
    body = fixture();
    body["system"][1]["cache_control"] = Value::Null;
    refused(&body);
    body = fixture();
    body["system"][1]["cache_control"]["ttl"] = json!("1h");
    refused(&body);
    body = fixture();
    body["system"][1]["type"] = json!("foreign");
    refused(&body);
    body = fixture();
    body["system"] = json!(SDK_IDENTITY);
    refused(&body);
}

#[test]
fn unverified_billing_versions_entrypoints_and_suffixes_are_refused() {
    for text in [
        "x-anthropic-billing-header: cc_version=2.1.292.abc; cc_entrypoint=sdk-cli;",
        "x-anthropic-billing-header: cc_version=2.1.291.abc; cc_entrypoint=cli;",
        "x-anthropic-billing-header: cc_version=2.1.291.ab; cc_entrypoint=sdk-cli;",
        "x-anthropic-billing-header: cc_version=2.1.291.xyz; cc_entrypoint=sdk-cli;",
        "x-anthropic-billing-header: cc_version=2.1.291.abc; cc_entrypoint=sdk-cli; foreign=true;",
    ] {
        let mut body = fixture();
        body["system"][0]["text"] = json!(text);
        refused(&body);
    }
}

#[test]
fn native_metadata_user_id_must_be_present_and_nonempty() {
    let mut missing = fixture();
    missing.as_object_mut().unwrap().remove("metadata");
    refused(&missing);
    for metadata in [
        json!({}),
        json!({"user_id": ""}),
        json!({"user_id": null}),
        json!({"user_id": {}}),
    ] {
        let mut body = fixture();
        body["metadata"] = metadata;
        refused(&body);
    }
}

#[test]
fn duplicate_prefix_fields_are_not_an_exact_structure() {
    let request = fixture();
    let body = serde_json::to_string(&request).unwrap();
    for block in &request["system"].as_array().unwrap()[..2] {
        let block = serde_json::to_string(block).unwrap();
        let repeated_type = block.replacen(
            "\"type\":\"text\"",
            "\"type\":\"text\",\"type\":\"text\"",
            1,
        );
        let duplicate = body.replacen(&block, &repeated_type, 1);
        assert_ne!(duplicate, body);
        assert_eq!(
            VerifiedNativeShape.validate(AuthKind::AnthropicOAuth, duplicate.as_bytes()),
            Err(CredentialError::UnverifiedNativeShape)
        );
    }
}

#[test]
fn api_key_bodies_need_no_oauth_identity() {
    assert_eq!(
        VerifiedNativeShape.validate(AuthKind::AnthropicApiKey, br#"{"messages":[]}"#),
        Ok(())
    );
}

struct UnusedServices;
impl Clock for UnusedServices {
    fn now_ms(&self) -> u64 {
        0
    }
}
#[async_trait]
impl CredentialProvider for UnusedServices {
    async fn roster(&self) -> Result<Vec<AccountCandidate>, CredentialError> {
        panic!("unregistered traffic reached the vault")
    }
    async fn get_scoped(&self, _: &str, _: u64) -> Result<CredentialLease, CredentialError> {
        panic!("unregistered traffic read a lease")
    }
    async fn report_auth_failure(&self, _: AuthFailureReport) -> Result<(), CredentialError> {
        panic!("unregistered traffic reported auth")
    }
}
#[async_trait]
impl AccountRouter for UnusedServices {
    async fn select(
        &self,
        _: &str,
        _: &str,
        _: &[AccountCandidate],
    ) -> Result<String, CredentialError> {
        panic!("unregistered traffic reached the router")
    }
    async fn observe(&self, _: AttemptReport) -> Result<(), CredentialError> {
        panic!("unregistered traffic reported routing")
    }
}
struct UnreachableShape;
impl NativeShapeGate for UnreachableShape {
    fn validate(&self, _: AuthKind, _: &[u8]) -> Result<(), CredentialError> {
        panic!("unregistered traffic reached the native validator")
    }
}

#[tokio::test]
async fn unregistered_traffic_never_reaches_native_validator() {
    let services = Arc::new(UnusedServices);
    let registry = MemoryInstanceRegistry::new(RegistryServices {
        clock: services.clone(),
        credentials: services.clone(),
        router: services,
        shape: Arc::new(UnreachableShape),
        header_timeout_ms: 120_000,
    });
    // User-owned requests bypass this validator even when their body lacks its prefix.
    let mut incoming = HeaderMap::new();
    incoming.insert(
        "authorization",
        HeaderValue::from_static("Bearer synthetic-user-credential"),
    );
    incoming.insert(
        "x-claude-code-session-id",
        HeaderValue::from_static("00000000-0000-4000-8000-000000000042"),
    );
    for wrapper in [false, true] {
        if wrapper {
            incoming.insert(
                "x-ck-instance",
                HeaderValue::from_static("unregistered-user-wrapper"),
            );
        }
        let plan = registry
            .prepare(OutboundRequest {
                headers: &incoming,
                path: "/v1/messages",
                body: br#"{"model":"synthetic","messages":[]}"#,
                additional_betas: &[],
            })
            .await;
        let RequestPlan::Passthrough(headers) = plan else {
            panic!("user traffic did not pass through: {plan:?}")
        };
        assert_eq!(headers, incoming);
    }
}

fn verify_fixture_headers(request: &Value) {
    let incoming: HeaderMap = request["headers"]
        .as_object()
        .unwrap()
        .iter()
        .map(|(name, value)| {
            (
                HeaderName::from_bytes(name.as_bytes()).unwrap(),
                HeaderValue::from_str(value.as_str().unwrap()).unwrap(),
            )
        })
        .collect();
    let lease = CredentialLease {
        credential_id: "synthetic".into(),
        account_id: "synthetic".into(),
        auth_kind: AuthKind::AnthropicOAuth,
        record_version: 1,
        expires_at_ms: Some(u64::MAX),
        authorized_at_ms: 0,
        secret: SecretBytes::new(b"synthetic-gateway-token".to_vec()),
    };
    let outgoing = headers::assemble(&incoming, &lease, &[], &UnusedServices).unwrap();
    assert!(!outgoing.contains_key("x-api-key"));
    assert!(!outgoing.contains_key("x-ck-instance"));
    assert_eq!(outgoing["authorization"], "Bearer synthetic-gateway-token");
    assert_eq!(outgoing["x-app"], "cli");
    assert_eq!(outgoing["user-agent"], incoming["user-agent"]);
    assert_eq!(
        outgoing["anthropic-beta"],
        format!(
            "{},oauth-2025-04-20",
            incoming["anthropic-beta"].to_str().unwrap()
        )
    );
}

#[test]
fn consolidated_fixture_matches_real_system_anchor_assembly() {
    let native = fixture();
    let bytes = serde_json::to_vec(&native).unwrap();
    let crate::guidance::AppendOutcome::Appended(consolidated) =
        crate::guidance::consolidate_system_anchor(&bytes)
    else {
        panic!("captured system markers were not consolidated")
    };
    let outbound: Value = serde_json::from_slice(&consolidated).unwrap();
    let derived: Value = serde_json::from_str(FIXTURES[7]).unwrap();
    assert_eq!(outbound, derived["body"]);
    assert!(outbound["system"][1].get("cache_control").is_none());
    assert_eq!(outbound["system"][0], native["system"][0]);
    assert_eq!(outbound["system"][1]["text"], native["system"][1]["text"]);
    assert_eq!(outbound["metadata"], native["metadata"]);
    assert_eq!(outbound["thinking"], native["thinking"]);
    assert_eq!(
        VerifiedNativeShape.validate(AuthKind::AnthropicOAuth, &consolidated),
        Ok(())
    );
}

#[test]
fn fixtures_need_header_adaptation_only() {
    for fixture in FIXTURES {
        verify_fixture_headers(&serde_json::from_str(fixture).unwrap());
    }
}

#[test]
#[ignore = "requires local pinned Claude Code 2.1.291 and Node; only a private fake provider"]
fn real_claude_dummy_key_native_shape_recording() {
    let output = tempfile::tempdir().unwrap();
    let repo = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap()
        .parent()
        .unwrap();
    let status = std::process::Command::new(
        std::env::var("THALAMUS_NODE_BIN").unwrap_or_else(|_| "node".into()),
    )
    .arg(repo.join("probes/claude-code/record_credential_shape.mjs"))
    .arg(output.path())
    .status()
    .unwrap();
    assert!(status.success(), "isolated fixture recording failed");
    let mut checked = 0;
    for entry in std::fs::read_dir(output.path()).unwrap() {
        let path = entry.unwrap().path();
        if !path
            .file_name()
            .unwrap()
            .to_str()
            .unwrap()
            .starts_with("request-")
        {
            continue;
        }
        let request: Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
        assert_eq!(validate(&request["body"]), Ok(()));
        verify_fixture_headers(&request);
        checked += 1;
    }
    assert!(checked >= 5, "must record main, tool and subagent requests");
}
