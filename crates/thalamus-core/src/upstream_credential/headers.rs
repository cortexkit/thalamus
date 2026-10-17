use hyper::{header::HeaderValue, HeaderMap};

use super::{
    AuthKind, CodexAuthKind, CredentialError, CredentialLease, CredentialProvider, Lane,
    SecretBytes,
};
use crate::identity::INSTANCE_TOKEN_HEADER;

pub const DUMMY_API_KEY: &str = "thalamus-dummy-not-an-upstream-credential";
/// The placeholder bearer the Codex harness launches Codex with
/// (`thalamus-harness-codex` `config::DUMMY_TOKEN`). Codex sends it as
/// `authorization: Bearer <dummy>`; it is never a credential and never goes upstream.
pub const CODEX_DUMMY_API_KEY: &str = "dummy-not-a-user-credential";
pub const OAUTH_BETA: &str = "oauth-2025-04-20";
const VERSION: &str = "2023-06-01";

/// Exact-token stable union, shared by auth and thinking-binding additions.
pub fn merge_betas(
    headers: &mut HeaderMap,
    additional: &[&str],
    kind: AuthKind,
) -> Result<(), CredentialError> {
    let mut tokens = Vec::new();
    for line in headers.get_all("anthropic-beta") {
        append_tokens(
            &mut tokens,
            line.to_str().map_err(|_| CredentialError::InvalidHeader)?,
        )?;
    }
    for line in additional {
        append_tokens(&mut tokens, line)?;
    }
    match kind {
        AuthKind::AnthropicOAuth => append_tokens(&mut tokens, OAUTH_BETA)?,
        AuthKind::AnthropicApiKey => tokens.retain(|token| token != OAUTH_BETA),
    }
    headers.remove("anthropic-beta");
    if !tokens.is_empty() {
        let value =
            HeaderValue::from_str(&tokens.join(",")).map_err(|_| CredentialError::InvalidHeader)?;
        headers.insert("anthropic-beta", value);
    }
    Ok(())
}

fn append_tokens(tokens: &mut Vec<String>, line: &str) -> Result<(), CredentialError> {
    if !line.is_ascii() {
        return Err(CredentialError::InvalidHeader);
    }
    for token in line
        .split(',')
        .map(str::trim)
        .filter(|token| !token.is_empty())
    {
        if !token
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.'))
        {
            return Err(CredentialError::InvalidHeader);
        }
        if !tokens.iter().any(|existing| existing == token) {
            tokens.push(token.to_owned());
        }
    }
    Ok(())
}

pub(super) fn has_dummy(headers: &HeaderMap) -> bool {
    has_lane_dummy(Lane::ClaudeCode, headers)
}

pub(super) fn has_lane_dummy(lane: Lane, headers: &HeaderMap) -> bool {
    let dummy = lane.dummy_api_key().as_bytes();
    ["authorization", "x-api-key"].iter().any(|name| {
        headers.get_all(*name).iter().any(|value| {
            value
                .as_bytes()
                .windows(dummy.len())
                .any(|part| part == dummy)
        })
    })
}

/// Build the outbound headers for an admitted Codex request. Every client
/// credential header goes, the harness dummy included, together with the launch
/// token and hop-by-hop headers; then exactly one `authorization: Bearer <access
/// token>` is added. The gateway attaches nothing else that is secret: never a
/// refresh token, never an API key. Everything else Codex sent is forwarded unchanged
/// and in Codex's order: the result is rebuilt from the incoming headers rather than
/// edited in place, because removing from a `HeaderMap` moves its last header into
/// the gap.
pub fn assemble_codex_headers(
    incoming: &HeaderMap,
    access_token: &SecretBytes,
) -> Result<HeaderMap, CredentialError> {
    let kept = strip_transport(incoming)?;
    let mut headers = HeaderMap::new();
    for (name, value) in incoming {
        // Remove the client's credentials explicitly rather than relying on a later
        // replace: the attach below appends, so a dummy that survived this step would
        // be sent upstream next to the real token.
        if kept.contains_key(name) && !matches!(name.as_str(), "authorization" | "x-api-key")
        {
            headers.append(name, value.clone());
        }
    }
    let token = access_token.bytes();
    if token.is_empty() || !token.iter().all(u8::is_ascii_graphic) {
        return Err(CredentialError::InvalidHeader);
    }
    let rules = CodexAuthKind::ChatGptOAuth.header_rules();
    let mut bytes = rules.prefix.as_bytes().to_vec();
    bytes.extend_from_slice(token);
    let temporary = SecretBytes::new(bytes);
    let mut value =
        HeaderValue::from_bytes(temporary.bytes()).map_err(|_| CredentialError::InvalidHeader)?;
    value.set_sensitive(true);
    headers.append(rules.name, value);
    Ok(headers)
}

/// Copy the client headers without Connection-nominated, hop-by-hop, recomputed
/// and gateway-internal ones. Connection nominations are untrusted; they are
/// removed before any credential is added, so a client cannot nominate the
/// gateway's own authorization away.
fn strip_transport(incoming: &HeaderMap) -> Result<HeaderMap, CredentialError> {
    let mut headers = incoming.clone();
    for line in incoming.get_all("connection") {
        let line = line.to_str().map_err(|_| CredentialError::InvalidHeader)?;
        for name in line
            .split(',')
            .map(str::trim)
            .filter(|name| !name.is_empty())
        {
            let name = hyper::header::HeaderName::from_bytes(name.as_bytes())
                .map_err(|_| CredentialError::InvalidHeader)?;
            headers.remove(name);
        }
    }
    for name in [
        "connection",
        "keep-alive",
        "proxy-authenticate",
        "proxy-authorization",
        "te",
        "trailer",
        "transfer-encoding",
        "upgrade",
        "host",
        "content-length",
        INSTANCE_TOKEN_HEADER,
    ] {
        headers.remove(name);
    }
    Ok(headers)
}

pub(super) fn assemble(
    incoming: &HeaderMap,
    lease: &CredentialLease,
    additional: &[&str],
    provider: &dyn CredentialProvider,
) -> Result<HeaderMap, CredentialError> {
    for version in incoming.get_all("anthropic-version") {
        if version.as_bytes() != VERSION.as_bytes() {
            return Err(CredentialError::UnsupportedVersion);
        }
    }
    let mut headers = strip_transport(incoming)?;
    // Beta features are part of the native request's contract. Rebuild their
    // gateway-owned union from every client line after hop-by-hop stripping;
    // a Connection nomination must not silently erase a required feature token.
    headers.remove("anthropic-beta");
    for value in incoming.get_all("anthropic-beta") {
        headers.append("anthropic-beta", value.clone());
    }
    provider.merge_beta_headers(&mut headers, additional, lease.auth_kind)?;
    headers.insert("anthropic-version", HeaderValue::from_static(VERSION));
    if let Some(x_app) = provider.auth_header_rules(lease.auth_kind).x_app {
        headers.insert("x-app", HeaderValue::from_static(x_app));
    }
    attach_auth(&mut headers, lease, provider)?;
    Ok(headers)
}

pub(super) fn attach_auth(
    headers: &mut HeaderMap,
    lease: &CredentialLease,
    provider: &dyn CredentialProvider,
) -> Result<(), CredentialError> {
    headers.remove("authorization");
    headers.remove("x-api-key");
    validate_secret(lease)?;
    let rules = provider.auth_header_rules(lease.auth_kind);
    let mut bytes = rules.prefix.as_bytes().to_vec();
    bytes.extend_from_slice(lease.secret.bytes());
    let temporary = SecretBytes::new(bytes);
    let mut value =
        HeaderValue::from_bytes(temporary.bytes()).map_err(|_| CredentialError::InvalidHeader)?;
    value.set_sensitive(true);
    headers.insert(rules.name, value);
    Ok(())
}

pub(super) fn validate_secret(lease: &CredentialLease) -> Result<(), CredentialError> {
    if lease.secret.bytes().is_empty() || !lease.secret.bytes().iter().all(u8::is_ascii_graphic) {
        return Err(CredentialError::InvalidHeader);
    }
    Ok(())
}
