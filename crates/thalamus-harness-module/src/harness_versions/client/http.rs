use std::time::Duration;

use bytes::Bytes;
use http_body_util::{BodyExt, Empty, Limited};
use hyper::{
    header::{CONNECTION, IF_NONE_MATCH, USER_AGENT},
    Request, StatusCode, Uri,
};
use hyper_rustls::{HttpsConnector, HttpsConnectorBuilder};
use hyper_util::{
    client::legacy::connect::HttpConnector, client::legacy::Client, rt::TokioExecutor,
};

use crate::harness_versions::envelope::MAX_ENVELOPE_BYTES;

const TIMEOUT: Duration = Duration::from_secs(60);
const AGENT: &str = concat!("ck-thalamus-harness/", env!("CARGO_PKG_VERSION"));

/// Where the signed list is fetched.
#[derive(Clone, Debug)]
pub struct ListEndpoint(Uri);

impl ListEndpoint {
    /// The list of every CortexKit computer.
    pub fn public() -> Self {
        Self(Uri::from_static(
            "https://models.cortexkit.io/v1/harness-versions",
        ))
    }

    /// A stand-in at one of the two literal loopback addresses.
    #[cfg(test)]
    pub fn parse(url: &str) -> Result<Self, String> {
        if url.contains('#') {
            return Err("list endpoint URL may not have a fragment".into());
        }
        let uri: Uri = url
            .parse()
            .map_err(|why| format!("invalid list endpoint URL: {why}"))?;
        if !matches!(uri.scheme_str(), Some("http" | "https")) {
            return Err("list endpoint URL must use HTTP or HTTPS".into());
        }
        let authority = uri
            .authority()
            .ok_or("list endpoint URL has no authority")?;
        let host = authority.host();
        if !matches!(host, "127.0.0.1" | "[::1]") {
            return Err("list endpoint host must be the literal 127.0.0.1 or [::1]".into());
        }
        // Check the whole authority, not just the host returned by the URI parser.
        match authority.as_str().strip_prefix(host) {
            Some("") => (),
            Some(suffix)
                if suffix.strip_prefix(':').is_some_and(|port| {
                    !port.is_empty()
                        && port.bytes().all(|byte| byte.is_ascii_digit())
                        && port.parse::<u16>().is_ok_and(|port| port != 0)
                }) => {}
            _ => return Err("list endpoint requires a valid port and no credentials".into()),
        }
        Ok(Self(uri))
    }
}

enum DirectClient {
    Http(Client<HttpConnector, Empty<Bytes>>),
    Https(Client<HttpsConnector<HttpConnector>, Empty<Bytes>>),
}

pub(super) struct Transport {
    endpoint: ListEndpoint,
    client: DirectClient,
}

#[derive(Debug)]
pub(super) enum Reply {
    Envelope(Bytes),
    NotModified,
}

impl Transport {
    pub(super) fn new(endpoint: ListEndpoint) -> Result<Self, String> {
        // Hyper's direct connector has no environment proxy or redirect layer. Do not retry
        // connections or pool them; each scheduled attempt represents a single GET.
        let mut builder = Client::builder(TokioExecutor::new());
        builder
            .retry_canceled_requests(false)
            .pool_max_idle_per_host(0);
        let client = if endpoint.0.scheme_str() == Some("https") {
            let tls = crate::upstream_tls::config()
                .map_err(|why| format!("cannot configure list endpoint TLS: {why}"))?;
            let connector = HttpsConnectorBuilder::new()
                .with_tls_config(tls)
                .https_only()
                .enable_http1()
                .build();
            DirectClient::Https(builder.build(connector))
        } else {
            DirectClient::Http(builder.build_http())
        };
        Ok(Self { endpoint, client })
    }

    pub(super) async fn fetch(&self, seq: Option<u64>) -> Result<Reply, String> {
        tokio::time::timeout(TIMEOUT, self.get(seq))
            .await
            .map_err(|_| "list request did not complete within 60 seconds".to_owned())?
    }

    async fn get(&self, seq: Option<u64>) -> Result<Reply, String> {
        let mut request = Request::get(self.endpoint.0.clone())
            .header(USER_AGENT, AGENT)
            .header(CONNECTION, "close");
        if let Some(seq) = seq {
            request = request.header(IF_NONE_MATCH, format!("\"hv-{seq}\""));
        }
        let request = request.body(Empty::new()).map_err(|why| why.to_string())?;
        let response = match &self.client {
            DirectClient::Http(client) => client.request(request).await,
            DirectClient::Https(client) => client.request(request).await,
        }
        .map_err(|why| format!("list request failed: {why}"))?;

        match response.status() {
            StatusCode::NOT_MODIFIED => Ok(Reply::NotModified),
            StatusCode::OK => {
                let body = Limited::new(response.into_body(), MAX_ENVELOPE_BYTES)
                    .collect()
                    .await
                    .map_err(|why| format!("cannot read list response body: {why}"))?;
                Ok(Reply::Envelope(body.to_bytes()))
            }
            status if status.is_redirection() => Err(format!("list endpoint redirected: {status}")),
            status => Err(format!("list endpoint returned {status}")),
        }
    }
}
