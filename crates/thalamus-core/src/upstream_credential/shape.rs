//! Recognize Claude Code 2.1.291's billing-then-SDK-identity Messages prefix.
//!
//! Requests recorded with a dummy API key and a loopback fake provider establish
//! the SDK entrypoint's structure, not arbitrary Claude-like prompts. Validation
//! reads outbound bytes; it never serializes a replacement body or manufactures
//! billing, identity, metadata, or thinking settings.

use serde::Deserialize;
use serde_json::value::RawValue;

use super::{AuthKind, CredentialError, NativeShapeGate};

const SDK_IDENTITY: &str = "You are a Claude agent, built on Anthropic's Claude Agent SDK.";
const BILLING_PREFIX: &str = "x-anthropic-billing-header: cc_version=2.1.291.";

/// Admit the billing/identity block order and text recorded in
/// `tests/fixtures/cc-credential`. Requests not registered with
/// `MemoryInstanceRegistry` bypass this policy.
pub struct VerifiedNativeShape;

impl NativeShapeGate for VerifiedNativeShape {
    fn validate(&self, kind: AuthKind, body: &[u8]) -> Result<(), CredentialError> {
        if kind == AuthKind::AnthropicApiKey {
            return Ok(());
        }
        let valid = || -> Option<()> {
            let request: ShapeBody = serde_json::from_slice(body).ok()?;
            let billing: BillingBlock = serde_json::from_str(request.system.first()?.get()).ok()?;
            let identity: IdentityBlock =
                serde_json::from_str(request.system.get(1)?.get()).ok()?;
            if billing.kind != "text" || !verified_billing(&billing.text) {
                return None;
            }
            if identity.kind != "text"
                || identity.text != SDK_IDENTITY
                || identity
                    .cache_control
                    .is_some_and(|cache| cache.kind != "ephemeral")
                || request.metadata.user_id.is_empty()
            {
                return None;
            }
            Some(())
        };
        valid().ok_or(CredentialError::UnverifiedNativeShape)
    }
}

// The three hexadecimal characters vary with the native prompt. All surrounding
// syntax, version, entrypoint, and the optional subagent suffix are fixture-pinned.
fn verified_billing(text: &str) -> bool {
    let Some(tail) = text.strip_prefix(BILLING_PREFIX) else {
        return false;
    };
    let digest = tail
        .strip_suffix("; cc_entrypoint=sdk-cli;")
        .or_else(|| tail.strip_suffix("; cc_entrypoint=sdk-cli; cc_is_subagent=true;"));
    digest.is_some_and(|digest| {
        digest.len() == 3
            && digest
                .bytes()
                .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    })
}

#[derive(Deserialize)]
struct ShapeBody {
    system: Vec<Box<RawValue>>,
    metadata: Metadata,
}

#[derive(Deserialize)]
struct Metadata {
    user_id: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct BillingBlock {
    #[serde(rename = "type")]
    kind: String,
    text: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct IdentityBlock {
    #[serde(rename = "type")]
    kind: String,
    text: String,
    // guidance::consolidate_system_anchor moves system cache markers to the final
    // block. The identity marker may therefore be absent, or exactly ephemeral,
    // as captured; null and other marker shapes were not recorded.
    #[serde(default, deserialize_with = "present_cache")]
    cache_control: Option<IdentityCache>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct IdentityCache {
    #[serde(rename = "type")]
    kind: String,
}

fn present_cache<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<IdentityCache>, D::Error> {
    IdentityCache::deserialize(deserializer).map(Some)
}

#[cfg(test)]
mod tests;
