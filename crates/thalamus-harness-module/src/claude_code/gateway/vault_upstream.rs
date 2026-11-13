//! Build a company upstream from the scoped read that also supplies its one secret.
use super::{AuthScheme, GatewayAuth, GatewayUpstream, Upstream};
use cortexkit_claustrum_client::ResolvedCredential;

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
            },
        },
        headers: read.headers.clone().ok_or("gateway_headers_missing")?,
        hosts: read.hosts.clone().ok_or("gateway_hosts_missing")?,
    };
    gateway.validate()?;
    Ok(Upstream::Gateway(gateway))
}

/// Read bounded auth-error bodies before reporting the refusal, so routing hears the
/// provider's structured code before the response can end the run. Other responses
/// remain streamed, and the auth-error bytes are returned unchanged.
pub(super) async fn auth_response(
    response: hyper::Response<hyper::body::Incoming>,
    lease: &super::credential::Lease,
) -> Result<(hyper::Response<super::GatewayBody>, Option<String>), super::Refusal> {
    use http_body_util::{BodyExt, Full, Limited};
    if !lease.upstream.gateway() || !matches!(response.status().as_u16(), 401 | 403) {
        return Ok((
            response.map(|body| {
                body.map_err(|error| -> super::BoxError { error.into() })
                    .boxed_unsync()
            }),
            None,
        ));
    }
    let (parts, body) = response.into_parts();
    let bytes = tokio::time::timeout(
        std::time::Duration::from_secs(30),
        Limited::new(body, super::forward::MAX_REQUEST_BODY).collect(),
    )
    .await
    .map_err(|_| super::Refusal::upstream("gateway_auth_response_timed_out"))?
    .map_err(|_| super::Refusal::upstream("gateway_auth_response_unreadable"))?
    .to_bytes();
    let value = serde_json::from_slice::<serde_json::Value>(&bytes).ok();
    let provider_code = value
        .as_ref()
        .and_then(|value| {
            value["error"]["code"]
                .as_str()
                .or_else(|| value["error"]["type"].as_str())
        })
        .filter(|code| {
            crate::routing::usable_provider_code(code)
                && !code
                    .as_bytes()
                    .windows(lease.token.bytes().len())
                    .any(|w| w == lease.token.bytes())
                && match &lease.upstream {
                    Upstream::Gateway(gateway) => !gateway
                        .headers
                        .values()
                        .any(|value| !value.is_empty() && code.contains(value)),
                    _ => true,
                }
        })
        .map(str::to_owned);
    let response = hyper::Response::from_parts(
        parts,
        Full::new(bytes)
            .map_err(|never| -> super::BoxError { match never {} })
            .boxed_unsync(),
    );
    Ok((response, provider_code))
}
