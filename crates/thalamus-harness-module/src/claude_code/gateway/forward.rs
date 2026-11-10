//! Carrying a request to the provider: reading Claude Code's body within limits, the
//! headers that go upstream, and the client that sends them.

use super::{credential::Token, Refusal};
use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::{
    body::{Body, Incoming},
    header::{HeaderName, HeaderValue},
    HeaderMap, Request, Response, Uri,
};
use hyper_util::{
    client::legacy::{connect::HttpConnector, Client},
    rt::TokioExecutor,
};
use std::time::Duration;

/// The largest request body the gateway reads. Claude Code's requests are far smaller;
/// this only stops a broken or hostile local client from filling memory.
pub(super) const MAX_REQUEST_BODY: usize = 64 * 1024 * 1024;

/// The longest the gateway spends reading one request body, so an upload that never
/// ends can't hold a connection forever.
const REQUEST_BODY_TIMEOUT: Duration = Duration::from_secs(30);

/// The longest the gateway waits for the provider's response headers (not for the whole
/// streamed response), so a provider that never answers doesn't hold the session.
const RESPONSE_HEADER_TIMEOUT: Duration = Duration::from_secs(120);

/// The Anthropic API version Claude Code 2.1.318 speaks and the gateway forwards.
const ANTHROPIC_VERSION: &str = cortexkit_anthropic_policy::ANTHROPIC_VERSION;

/// Where requests go.
#[derive(Clone, Debug)]
pub struct Upstream {
    base: Uri,
}

impl Upstream {
    /// Anthropic's API.
    pub fn anthropic() -> Self {
        Self {
            base: Uri::from_static("https://api.anthropic.com"),
        }
    }

    /// A stand-in for Anthropic's API reached over plain HTTP at `authority`
    /// (`host:port`), for tests.
    pub fn plain_http(authority: &str) -> Result<Self, String> {
        let base = Uri::builder()
            .scheme("http")
            .authority(authority)
            .path_and_query("/")
            .build()
            .map_err(|error| format!("not a host and port: {error}"))?;
        Ok(Self { base })
    }
}

/// Sends requests to the [`Upstream`].
pub(super) struct Sender {
    base: Uri,
    client: Transport,
}

enum Transport {
    Tls(Client<hyper_rustls::HttpsConnector<HttpConnector>, Full<Bytes>>),
    /// A stand-in on loopback, reached without TLS or a trust store.
    Plain(Client<HttpConnector, Full<Bytes>>),
}

impl Sender {
    /// Fails when the upstream needs TLS and the machine's trust store has no usable
    /// root certificate: the gateway never falls back to trusting other authorities.
    pub(super) fn new(upstream: Upstream) -> std::io::Result<Self> {
        let builder = Client::builder(TokioExecutor::new());
        let client = if upstream.base.scheme_str() == Some("http") {
            Transport::Plain(builder.build(HttpConnector::new()))
        } else {
            Transport::Tls(
                builder.build(
                    hyper_rustls::HttpsConnectorBuilder::new()
                        .with_native_roots()?
                        .https_only()
                        .enable_http1()
                        .build(),
                ),
            )
        };
        Ok(Self {
            base: upstream.base,
            client,
        })
    }

    /// Send one request and wait for the response headers.
    pub(super) async fn send(
        &self,
        path_and_query: &str,
        headers: HeaderMap,
        body: Bytes,
    ) -> Result<Response<Incoming>, Refusal> {
        let mut parts = self.base.clone().into_parts();
        parts.path_and_query = Some(
            path_and_query
                .parse()
                .map_err(|_| Refusal::invalid("the request path can't be forwarded"))?,
        );
        let uri = Uri::from_parts(parts)
            .map_err(|_| Refusal::invalid("the request path can't be forwarded"))?;
        let mut request = Request::post(uri)
            .body(Full::new(body))
            .map_err(|_| Refusal::invalid("the request can't be forwarded"))?;
        *request.headers_mut() = headers;
        let sent = async {
            match &self.client {
                Transport::Tls(client) => client.request(request).await,
                Transport::Plain(client) => client.request(request).await,
            }
        };
        match tokio::time::timeout(RESPONSE_HEADER_TIMEOUT, sent).await {
            Ok(Ok(response)) => Ok(response),
            Ok(Err(error)) => Err(Refusal::upstream(&format!(
                "the provider could not be reached: {error}"
            ))),
            Err(_) => Err(Refusal::upstream_timeout()),
        }
    }
}

/// Read a whole request body, within [`MAX_REQUEST_BODY`] and the read timeout.
pub(super) async fn collect<B>(mut body: B) -> Result<Bytes, Refusal>
where
    B: Body<Data = Bytes> + Unpin,
    B::Error: std::fmt::Display,
{
    tokio::time::timeout(REQUEST_BODY_TIMEOUT, async move {
        let mut collected = Vec::new();
        while let Some(frame) = body.frame().await {
            let frame = frame.map_err(|error| {
                Refusal::invalid(&format!("the request body could not be read: {error}"))
            })?;
            if let Some(data) = frame.data_ref() {
                if collected.len() + data.len() > MAX_REQUEST_BODY {
                    return Err(Refusal::too_large());
                }
                collected.extend_from_slice(data);
            }
        }
        Ok(Bytes::from(collected))
    })
    .await
    .map_err(|_| Refusal::invalid("the request body was not read in time"))?
}

/// Headers that belong to one connection (RFC 9110 section 7.6.1), plus the two the
/// client recomputes for the request it sends.
const HOP_BY_HOP: &[&str] = &[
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
];

/// The headers a `Connection` header names as belonging to this connection only.
fn connection_named(headers: &HeaderMap) -> Vec<String> {
    headers
        .get_all("connection")
        .iter()
        .filter_map(|line| line.to_str().ok())
        .flat_map(|line| line.split(','))
        .map(|name| name.trim().to_ascii_lowercase())
        .filter(|name| !name.is_empty())
        .collect()
}

/// The headers sent upstream: [`without_credential`], with the account's OAuth credential.
pub(super) fn upstream_headers(incoming: &HeaderMap, token: &Token) -> Result<HeaderMap, Refusal> {
    let policy = cortexkit_anthropic_policy::header_policy(
        cortexkit_anthropic_policy::AuthKind::OAuth,
        cortexkit_anthropic_policy::Features::default(),
    );
    let mut headers = without_credential(incoming)?;
    let mut credential = policy.credential.prefix.as_bytes().to_vec();
    credential.extend_from_slice(token.bytes());
    let value = HeaderValue::from_bytes(&credential);
    credential.fill(0);
    let mut value =
        value.map_err(|_| Refusal::credential("the vault's token can't be sent in a header"))?;
    value.set_sensitive(true);
    headers.insert(HeaderName::from_static(policy.credential.name), value);
    Ok(headers)
}

/// The headers sent upstream, but for the credential: Claude Code's own, in its order,
/// without its credentials, its connection headers and its compression offer, and with
/// the betas and app header an OAuth request carries.
///
/// The response must arrive uncompressed so the tool names in it can be renamed back;
/// that's why Claude Code's `accept-encoding` is replaced.
pub(super) fn without_credential(incoming: &HeaderMap) -> Result<HeaderMap, Refusal> {
    for version in incoming.get_all("anthropic-version") {
        if version.as_bytes() != ANTHROPIC_VERSION.as_bytes() {
            return Err(Refusal::invalid(
                "the request asks for an Anthropic API version this gateway doesn't forward",
            ));
        }
    }
    let policy = cortexkit_anthropic_policy::header_policy(
        cortexkit_anthropic_policy::AuthKind::OAuth,
        cortexkit_anthropic_policy::Features::default(),
    );
    let named = connection_named(incoming);
    let replaced = [
        "authorization",
        "x-api-key",
        "accept-encoding",
        "anthropic-beta",
        "anthropic-version",
        "x-app",
    ];
    let mut headers = HeaderMap::new();
    for (name, value) in incoming {
        let name_str = name.as_str();
        if HOP_BY_HOP.contains(&name_str)
            || replaced.contains(&name_str)
            || named.iter().any(|n| n == name_str)
        {
            continue;
        }
        headers.append(name.clone(), value.clone());
    }
    let lines = incoming
        .get_all("anthropic-beta")
        .iter()
        .map(|line| {
            line.to_str()
                .map_err(|_| Refusal::invalid("an anthropic-beta header is not text"))
        })
        .collect::<Result<Vec<_>, _>>()?;
    let betas = cortexkit_anthropic_policy::merge_beta_headers(
        lines.into_iter().chain(policy.beta.as_deref()),
    )
    .map_err(|_| Refusal::invalid("an anthropic-beta header is malformed"))?;
    if !betas.is_empty() {
        headers.insert(
            "anthropic-beta",
            HeaderValue::from_str(&betas)
                .map_err(|_| Refusal::invalid("an anthropic-beta header is malformed"))?,
        );
    }
    headers.insert(
        "anthropic-version",
        HeaderValue::from_static(ANTHROPIC_VERSION),
    );
    if let Some(app) = policy.x_app {
        headers.insert("x-app", HeaderValue::from_static(app));
    }
    headers.insert("accept-encoding", HeaderValue::from_static("identity"));
    Ok(headers)
}

/// The provider's response headers as Claude Code gets them: without connection headers,
/// and without a length, since a renamed body can differ in length.
pub(super) fn response_headers(upstream: &HeaderMap) -> HeaderMap {
    let named = connection_named(upstream);
    let mut headers = HeaderMap::new();
    for (name, value) in upstream {
        let name_str = name.as_str();
        if HOP_BY_HOP.contains(&name_str) || named.iter().any(|n| n == name_str) {
            continue;
        }
        headers.append(name.clone(), value.clone());
    }
    headers
}
