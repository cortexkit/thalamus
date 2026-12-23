//! Build a company upstream from the scoped read that also supplies its one secret.
use super::{credential::Lease, AuthScheme, GatewayAuth, GatewayUpstream, Upstream};
use cortexkit_claustrum_client::ResolvedCredential;
use hyper::{HeaderMap, StatusCode};

pub(super) fn from_read(read: &ResolvedCredential) -> Result<Upstream, String> {
    if read.invalid_key.is_some() {
        return Err("gateway_credential_invalid_key".into());
    }
    let auth = read.auth.as_ref().ok_or("gateway_auth_missing")?;
    let gateway = GatewayUpstream {
        base_url: read.base_url.clone().ok_or("gateway_base_url_missing")?,
        auth: GatewayAuth {
            header: auth.header.clone(),
            scheme: match auth.scheme {
                cortexkit_claustrum_client::AuthScheme::Bearer => AuthScheme::Bearer,
                cortexkit_claustrum_client::AuthScheme::Raw => AuthScheme::Raw,
                cortexkit_claustrum_client::AuthScheme::Key
                | cortexkit_claustrum_client::AuthScheme::Token
                | cortexkit_claustrum_client::AuthScheme::Basic
                | cortexkit_claustrum_client::AuthScheme::Other(_) => {
                    return Err("gateway_credential_decode_refused".into());
                }
            },
        },
        headers: read.headers.clone().ok_or("gateway_headers_missing")?,
        hosts: read.hosts.clone().ok_or("gateway_hosts_missing")?,
    };
    gateway.validate()?;
    Ok(Upstream::Gateway(gateway))
}

/// Remove company credential values reflected in response headers before any consumer
/// sees them. The downstream header allowlist is applied separately.
pub(super) fn remove_reflected_headers(headers: &mut HeaderMap, lease: &Lease) {
    let Upstream::Gateway(gateway) = &lease.upstream else {
        return;
    };
    let reflected: Vec<_> = headers
        .iter()
        .filter(|(_, value)| reflected_value(value.as_bytes(), lease, gateway))
        .map(|(name, _)| name.clone())
        .collect();
    for name in reflected {
        headers.remove(name);
    }
}

fn reflected_value(bytes: &[u8], lease: &Lease, gateway: &GatewayUpstream) -> bool {
    let contains = |value: &[u8]| {
        !value.is_empty() && bytes.windows(value.len()).any(|window| window == value)
    };
    contains(lease.token.bytes())
        || gateway
            .headers
            .values()
            .any(|value| contains(value.as_bytes()))
}

/// Give routing the bounded, structured provider code, but never send company
/// auth-error bytes to Claude Code. Other responses remain streamed.
pub(super) async fn auth_response(
    response: hyper::Response<super::GatewayBody>,
    lease: &Lease,
) -> (hyper::Response<super::GatewayBody>, Option<String>) {
    use http_body_util::BodyExt;
    /// The largest refusal read for its code.
    const MOST: usize = 64 * 1024 * 1024;
    let status = response.status();
    let (gateway, kind, reason) = match (&lease.upstream, status) {
        (Upstream::Gateway(gateway), StatusCode::UNAUTHORIZED) => (
            gateway,
            "authentication_error",
            "company_credential_refused: the company gateway rejected the credential",
        ),
        (Upstream::Gateway(gateway), StatusCode::FORBIDDEN) => (
            gateway,
            "permission_error",
            "company_credential_refused: the company gateway denied access with the credential",
        ),
        _ => return (response, None),
    };
    let (mut parts, mut body) = response.into_parts();
    // The status is authoritative even when the diagnostic body is absent or unreadable.
    let value = tokio::time::timeout(std::time::Duration::from_secs(30), async {
        let mut bytes = Vec::new();
        while let Some(frame) = body.frame().await {
            if let Ok(data) = frame.ok()?.into_data() {
                bytes.extend_from_slice(&data);
                if bytes.len() > MOST {
                    return None;
                }
            }
        }
        serde_json::from_slice::<serde_json::Value>(&bytes).ok()
    })
    .await
    .ok()
    .flatten();
    let provider_code = value
        .as_ref()
        .and_then(|value| {
            value["error"]["code"]
                .as_str()
                .or_else(|| value["error"]["type"].as_str())
        })
        .filter(|code| {
            crate::routing::usable_provider_code(code)
                && !reflected_value(code.as_bytes(), lease, gateway)
        })
        .map(str::to_owned);
    let (local, body) = super::Refusal::new(status, kind, reason, false)
        .response()
        .into_parts();
    parts.headers = super::forward::response_headers(&parts.headers);
    parts.headers.remove(hyper::header::CONTENT_ENCODING);
    parts.headers.extend(local.headers);
    let response = hyper::Response::from_parts(parts, body);
    (response, provider_code)
}
