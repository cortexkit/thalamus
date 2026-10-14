use hyper::{header::HeaderValue, HeaderMap};

use super::{AuthKind, CredentialError, CredentialLease, CredentialProvider, SecretBytes};

pub const DUMMY_API_KEY: &str = "thalamus-dummy-not-an-upstream-credential";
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
    ["authorization", "x-api-key"].iter().any(|name| {
        headers.get_all(*name).iter().any(|value| {
            value
                .as_bytes()
                .windows(DUMMY_API_KEY.len())
                .any(|part| part == DUMMY_API_KEY.as_bytes())
        })
    })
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
    let mut headers = incoming.clone();
    // Connection nominations are untrusted. Strip them before adding the owned
    // credential, so a client cannot nominate away the replacement authorization.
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
        "x-ck-instance",
    ] {
        headers.remove(name);
    }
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
