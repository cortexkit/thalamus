//! Carrying a request to the provider: reading Claude Code's body within limits, the
//! headers that go upstream, and the client that sends them.

use super::{credential::Token, Refusal, Unreached};
use bytes::Bytes;
use http_body_util::Full;
use hyper::{
    body::Incoming,
    header::{HeaderName, HeaderValue},
    HeaderMap, Request, Response, Uri,
};
use hyper_util::{
    client::legacy::{connect::HttpConnector, Client},
    rt::TokioExecutor,
};
use std::time::Duration;

/// The longest the gateway waits for the provider's response headers (not for the whole
/// streamed response), so a provider that never answers doesn't hold the session.
const RESPONSE_HEADER_TIMEOUT: Duration = Duration::from_secs(120);

/// The Anthropic API version Claude Code 2.1.318 speaks and the gateway forwards.
const ANTHROPIC_VERSION: &str = cortexkit_anthropic_policy::ANTHROPIC_VERSION;

/// Where the chosen credential sends a request. Subscription forwarding keeps the
/// existing OAuth policy; a company gateway uses its own endpoint and one secret.
#[derive(Clone, Debug)]
pub enum Upstream {
    Subscription,
    Gateway(GatewayUpstream),
    #[cfg(any(test, feature = "test-support"))]
    SubscriptionStandIn(Uri),
}

/// Routing metadata read beside the gateway's secret. Fixed header values are never
/// printed, even when an operator mistakenly puts sensitive material in one.
#[derive(Clone)]
pub struct GatewayUpstream {
    pub base_url: String,
    pub auth: GatewayAuth,
    pub headers: std::collections::BTreeMap<String, String>,
    pub hosts: Vec<String>,
}

impl std::fmt::Debug for GatewayUpstream {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GatewayUpstream")
            .field("base_url", &self.base_url)
            .field("auth", &self.auth)
            .field("headers", &"[redacted]")
            .field("hosts", &self.hosts)
            .finish()
    }
}

#[derive(Clone, Debug)]
pub struct GatewayAuth {
    pub header: String,
    pub scheme: AuthScheme,
}

#[derive(Clone, Copy, Debug)]
pub enum AuthScheme {
    Bearer,
    Raw,
}

impl GatewayUpstream {
    pub fn validate(&self) -> Result<(), String> {
        let base: Uri = self
            .base_url
            .parse()
            .map_err(|_| "gateway_base_url_invalid")?;
        let host = base
            .host()
            .ok_or("gateway_base_url_invalid: host missing")?;
        let authority = base
            .authority()
            .ok_or("gateway_base_url_invalid: authority missing")?;
        let port = authority
            .as_str()
            .strip_prefix(host)
            .ok_or("gateway_base_url_invalid: authority")?;
        if !port.is_empty()
            && !port
                .strip_prefix(':')
                .is_some_and(|port| port.parse::<u16>().is_ok_and(|port| port != 0))
        {
            return Err("gateway_base_url_invalid: port".into());
        }
        let host = host.trim_start_matches('[').trim_end_matches(']');
        if self.base_url.contains(['?', '#'])
            || self.base_url.ends_with('/')
            || base
                .authority()
                .is_some_and(|authority| authority.as_str().contains('@'))
        {
            return Err(
                "gateway_base_url_invalid: no userinfo, query, fragment or trailing slash allowed"
                    .into(),
            );
        }
        let loopback = host.eq_ignore_ascii_case("localhost")
            || host
                .parse::<std::net::IpAddr>()
                .is_ok_and(|ip| ip.is_loopback());
        if base.scheme_str() != Some("https") && !(base.scheme_str() == Some("http") && loopback) {
            return Err("gateway_transport_refused: HTTPS required except on loopback".into());
        }
        if !self.hosts.iter().any(|allowed| {
            allowed
                .trim_start_matches('[')
                .trim_end_matches(']')
                .eq_ignore_ascii_case(host)
        }) {
            return Err("gateway_hosts_mismatch: base_url host is not allowed".into());
        }
        let auth = HeaderName::from_bytes(self.auth.header.as_bytes())
            .map_err(|_| "gateway_auth_header_invalid")?;
        if HOP_BY_HOP.contains(&auth.as_str())
            || [
                "anthropic-beta",
                "anthropic-version",
                "x-app",
                "accept-encoding",
                "content-type",
            ]
            .contains(&auth.as_str())
        {
            return Err("gateway_auth_header_invalid: reserved header".into());
        }
        let mut seen = std::collections::BTreeSet::new();
        for (name, value) in &self.headers {
            let name = HeaderName::from_bytes(name.as_bytes())
                .map_err(|_| "gateway_fixed_header_invalid: name")?;
            if !seen.insert(name.as_str().to_owned()) {
                return Err(format!("gateway_fixed_header_invalid: duplicate {name}"));
            }
            // A string cannot prove that x-api-key is an inert placeholder rather than
            // a second secret. Gateways needing a dummy key require a typed vault field.
            if HOP_BY_HOP.contains(&name.as_str())
                || name == auth
                || [
                    "authorization",
                    "x-api-key",
                    "anthropic-beta",
                    "anthropic-version",
                    "x-app",
                    "accept-encoding",
                ]
                .contains(&name.as_str())
            {
                return Err(format!("gateway_fixed_header_refused: {name}"));
            }
            if value.trim_start().starts_with(['{', '[']) {
                return Err(format!(
                    "gateway_fixed_header_invalid: {name} looks like JSON"
                ));
            }
            HeaderValue::from_str(value)
                .map_err(|_| format!("gateway_fixed_header_invalid: {name}"))?;
        }
        Ok(())
    }
}

impl Upstream {
    /// Anthropic's API.
    pub fn anthropic() -> Self {
        Self::Subscription
    }

    /// A stand-in for Anthropic's API reached over plain HTTP at `authority`
    /// (`host:port`), for tests.
    #[cfg(any(test, feature = "test-support"))]
    pub fn plain_http(authority: &str) -> Result<Self, String> {
        let base = Uri::builder()
            .scheme("http")
            .authority(authority)
            .path_and_query("/")
            .build()
            .map_err(|error| format!("not a host and port: {error}"))?;
        Ok(Self::SubscriptionStandIn(base))
    }

    pub(super) fn gateway(&self) -> bool {
        matches!(self, Self::Gateway(_))
    }

    fn base(&self) -> Result<Uri, Refusal> {
        match self {
            Self::Subscription => Ok(Uri::from_static("https://api.anthropic.com")),
            Self::Gateway(gateway) => {
                gateway
                    .validate()
                    .map_err(|why| Refusal::credential(&why))?;
                gateway
                    .base_url
                    .parse()
                    .map_err(|_| Refusal::credential("gateway_base_url_invalid"))
            }
            #[cfg(any(test, feature = "test-support"))]
            Self::SubscriptionStandIn(base) => Ok(base.clone()),
        }
    }
}

/// Proof that the model catalog's trust state was checked for one send. [`Sender::send`]
/// takes it by value, so a retry has to be checked again.
pub(super) struct Cleared(());

/// Check that a model request built from `held` may go out now.
pub(super) async fn clear(
    sessions: &dyn super::GatewaySessions,
    held: &crate::catalog_trust::Held,
) -> Result<Cleared, crate::catalog_trust::TrustRefusal> {
    sessions.check_catalog(held).await.map(|()| Cleared(()))
}

/// Sends requests to the [`Upstream`].
pub(super) struct Sender {
    base: Uri,
    /// For a stand-in or a company gateway on this computer, which no proxy leads to.
    plain: Client<HttpConnector, Full<Bytes>>,
    tls: tokio::sync::OnceCell<TlsClient>,
}

type TlsClient = Client<crate::upstream_tls::Connector, Full<Bytes>>;

fn tls_client() -> std::io::Result<TlsClient> {
    Ok(Client::builder(TokioExecutor::new()).build(crate::upstream_tls::connector()?))
}

impl Sender {
    /// Fails for a gateway upstream, and for one whose address can't be used.
    pub(super) fn new(upstream: Upstream) -> std::io::Result<Self> {
        if upstream.gateway() {
            return Err(std::io::Error::other(
                "a gateway upstream must come from the chosen credential",
            ));
        }
        let base = upstream
            .base()
            .map_err(|_| std::io::Error::other("invalid subscription upstream"))?;
        let tls = tokio::sync::OnceCell::new();
        if base.scheme_str() == Some("https") {
            let _ = tls.set(tls_client()?);
        }
        Ok(Self {
            base,
            plain: Client::builder(TokioExecutor::new()).build(HttpConnector::new()),
            tls,
        })
    }

    /// The test fork tag may go only to a loopback subscription stand-in, never to a
    /// company gateway or Anthropic.
    #[cfg(feature = "test-support")]
    pub(super) fn uses_test_upstream(&self, upstream: &Upstream) -> bool {
        !upstream.gateway()
            && self.base.scheme_str() == Some("http")
            && self
                .base
                .authority()
                .and_then(|authority| authority.as_str().parse::<std::net::SocketAddr>().ok())
                .is_some_and(|address| address.ip().is_loopback())
    }

    /// Send one request and wait for the response headers.
    pub(super) async fn send(
        &self,
        _cleared: Cleared,
        upstream: &Upstream,
        path_and_query: &str,
        headers: HeaderMap,
        body: Bytes,
    ) -> Result<Response<Incoming>, Refusal> {
        let base = if upstream.gateway() {
            upstream.base()?
        } else {
            self.base.clone()
        };
        let path = format!("{}{path_and_query}", base.path().trim_end_matches('/'));
        let mut parts = base.into_parts();
        parts.path_and_query = Some(
            path.parse()
                .map_err(|_| Refusal::invalid("the request path can't be forwarded"))?,
        );
        let uri = Uri::from_parts(parts)
            .map_err(|_| Refusal::invalid("the request path can't be forwarded"))?;
        let plain = uri.scheme_str() == Some("http");
        let mut request = Request::post(uri)
            .body(Full::new(body))
            .map_err(|_| Refusal::invalid("the request can't be forwarded"))?;
        *request.headers_mut() = headers;
        let sent = async {
            if plain {
                self.plain.request(request).await
            } else {
                let client = self
                    .tls
                    .get_or_try_init(|| async { tls_client() })
                    .await
                    .map_err(|error| {
                        Refusal::upstream(&format!("TLS could not be prepared: {error}"))
                    })?;
                client.request(request).await
            }
            .map_err(|error| {
                let fault = crate::upstream_tls::connection_fault(&error);
                let unreached = fault
                    .map(Unreached::Fault)
                    .or_else(|| error.is_connect().then_some(Unreached::NoConnection));
                let why = crate::upstream_tls::proxy_words(&error);
                let why = why.unwrap_or_else(|| error.to_string());
                Refusal {
                    retry: !fault.is_some_and(crate::runner::connection::Fault::is_permanent),
                    unreached,
                    ..Refusal::upstream(&format!("the provider could not be reached: {why}"))
                }
            })
        };
        match tokio::time::timeout(RESPONSE_HEADER_TIMEOUT, sent).await {
            Ok(Ok(response)) => Ok(response),
            Ok(Err(error)) => Err(error),
            Err(_) => Err(Refusal::upstream_timeout()),
        }
    }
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

const OAUTH_REPLACED: &[&str] = &[
    "authorization",
    "x-api-key",
    "accept-encoding",
    BETA_HEADER,
    VERSION_HEADER,
    "x-app",
];
const BETA_HEADER: &str = "anthropic-beta";
const VERSION_HEADER: &str = "anthropic-version";
const GATEWAY_REPLACED: &[&str] = &["authorization", "x-api-key", "x-app", "accept-encoding"];

fn passes_untouched(name: &HeaderName, named: &[String], replaced: &[&str]) -> bool {
    let name = name.as_str();
    !HOP_BY_HOP.contains(&name) && !replaced.contains(&name) && !named.iter().any(|n| n == name)
}

fn gateway_passes(name: &HeaderName, named: &[String], credential: &str, auth: &str) -> bool {
    passes_untouched(name, named, GATEWAY_REPLACED)
        && name.as_str() != credential
        && !name.as_str().eq_ignore_ascii_case(auth)
}

/// Input lines used by the forward policy, without credentials or transport framing.
/// Keep the original Anthropic beta headers so forwarding can apply its policy again.
pub(super) fn fork_replay_headers(incoming: &HeaderMap, upstream: &Upstream) -> HeaderMap {
    let named = connection_named(incoming);
    let mut headers = HeaderMap::new();
    for (name, value) in incoming {
        if [
            "authorization",
            "x-api-key",
            "proxy-authorization",
            "cookie",
        ]
        .contains(&name.as_str())
        {
            continue;
        }
        let replay = match upstream {
            Upstream::Gateway(gateway) => {
                let policy = cortexkit_anthropic_policy::header_policy(
                    cortexkit_anthropic_policy::AuthKind::ApiKey,
                    cortexkit_anthropic_policy::Features::default(),
                );
                gateway_passes(name, &named, policy.credential.name, &gateway.auth.header)
                    && !gateway
                        .headers
                        .keys()
                        .any(|fixed| name.as_str().eq_ignore_ascii_case(fixed))
            }
            _ => {
                passes_untouched(name, &named, OAUTH_REPLACED)
                    || matches!(name.as_str(), BETA_HEADER | VERSION_HEADER)
            }
        };
        if replay {
            headers.append(name.clone(), value.clone());
        }
    }
    headers
}

/// The headers sent upstream: [`without_credential`], with the account's OAuth credential.
pub(super) fn upstream_headers(
    incoming: &HeaderMap,
    token: &Token,
    upstream: &Upstream,
) -> Result<HeaderMap, Refusal> {
    if let Upstream::Gateway(gateway) = upstream {
        return gateway_headers(incoming, token, gateway);
    }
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

fn gateway_headers(
    incoming: &HeaderMap,
    token: &Token,
    gateway: &GatewayUpstream,
) -> Result<HeaderMap, Refusal> {
    gateway
        .validate()
        .map_err(|why| Refusal::credential(&why))?;
    let policy = cortexkit_anthropic_policy::header_policy(
        cortexkit_anthropic_policy::AuthKind::ApiKey,
        cortexkit_anthropic_policy::Features::default(),
    );
    let auth = HeaderName::from_bytes(gateway.auth.header.as_bytes())
        .map_err(|_| Refusal::credential("gateway_auth_header_invalid"))?;
    let named = connection_named(incoming);
    let mut headers = HeaderMap::new();
    for (name, value) in incoming {
        if !gateway_passes(name, &named, policy.credential.name, auth.as_str()) {
            continue;
        }
        // API-key forwarding adds no OAuth betas or app header. In particular, keep
        // each beta/version line exactly as Claude Code sent it, without merging it.
        headers.append(name.clone(), value.clone());
    }
    let mut secret = match gateway.auth.scheme {
        AuthScheme::Bearer => b"Bearer ".to_vec(),
        AuthScheme::Raw => Vec::new(),
    };
    secret.extend_from_slice(token.bytes());
    let value = HeaderValue::from_bytes(&secret);
    secret.fill(0);
    let mut value = value.map_err(|_| Refusal::credential("gateway_auth_secret_invalid"))?;
    value.set_sensitive(true);
    headers.insert(auth, value);
    for (name, value) in &gateway.headers {
        let name = HeaderName::from_bytes(name.as_bytes())
            .map_err(|_| Refusal::credential("gateway_fixed_header_invalid"))?;
        let mut value = HeaderValue::from_str(value)
            .map_err(|_| Refusal::credential("gateway_fixed_header_invalid"))?;
        value.set_sensitive(true);
        headers.insert(name, value);
    }
    headers.insert("accept-encoding", HeaderValue::from_static("identity"));
    Ok(headers)
}

/// The headers sent upstream, but for the credential: Claude Code's own, in its order,
/// without its credentials, its connection headers and its compression offer, and with
/// the betas and app header an OAuth request carries.
///
/// The response must arrive uncompressed so the tool names in it can be renamed back;
/// that's why Claude Code's `accept-encoding` is replaced.
pub(super) fn without_credential(incoming: &HeaderMap) -> Result<HeaderMap, Refusal> {
    for version in incoming.get_all(VERSION_HEADER) {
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
    let mut headers = HeaderMap::new();
    for (name, value) in incoming {
        if !passes_untouched(name, &named, OAUTH_REPLACED) {
            continue;
        }
        headers.append(name.clone(), value.clone());
    }
    let lines = incoming
        .get_all(BETA_HEADER)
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
            BETA_HEADER,
            HeaderValue::from_str(&betas)
                .map_err(|_| Refusal::invalid("an anthropic-beta header is malformed"))?,
        );
    }
    headers.insert(VERSION_HEADER, HeaderValue::from_static(ANTHROPIC_VERSION));
    if let Some(app) = policy.x_app {
        headers.insert("x-app", HeaderValue::from_static(app));
    }
    headers.insert("accept-encoding", HeaderValue::from_static("identity"));
    Ok(headers)
}

/// Pass only the headers Claude Code uses to read the body, identify a request or back
/// off. The downstream connection computes its own framing for the rewritten body.
pub(super) fn response_headers(upstream: &HeaderMap) -> HeaderMap {
    const ALLOWED: &[&str] = &[
        "content-type",
        "content-encoding",
        "request-id",
        "retry-after",
        "retry-after-ms",
        "x-should-retry",
    ];
    let named = connection_named(upstream);
    let mut headers = HeaderMap::new();
    for (name, value) in upstream {
        let name_str = name.as_str();
        if !ALLOWED.contains(&name_str) || named.iter().any(|n| n == name_str) {
            continue;
        }
        headers.append(name.clone(), value.clone());
    }
    headers
}

#[cfg(test)]
mod connection_tests {
    use super::*;
    use crate::runner::connection::Fault;

    async fn refused(address: std::net::SocketAddr) -> Refusal {
        let base = format!("https://localhost:{}", address.port());
        let upstream = Upstream::SubscriptionStandIn(base.parse().unwrap());
        let sender = Sender::new(upstream.clone()).unwrap();
        let sent = sender.send(
            Cleared(()),
            &upstream,
            "/v1/messages",
            HeaderMap::new(),
            Bytes::from_static(b"{}"),
        );
        sent.await.expect_err("nothing was there to answer")
    }

    #[tokio::test]
    async fn a_certificate_nobody_signed_is_told_apart_from_no_connection_and_not_tried_again() {
        let refusal = refused(crate::upstream_tls::tests::untrusted_server().await).await;
        assert_eq!(refusal.status, hyper::StatusCode::BAD_GATEWAY);
        assert_eq!(refusal.unreached, Some(Unreached::Fault(Fault::Untrusted)));
        assert!(!refusal.retry);

        let closed = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let address = closed.local_addr().unwrap();
        drop(closed);
        let refusal = refused(address).await;
        assert_eq!(refusal.unreached, Some(Unreached::NoConnection));
        assert!(refusal.retry);
    }

    #[test]
    fn a_request_takes_the_computers_proxy_and_what_that_refuses_ends_with_its_code() {
        use crate::upstream_tls::proxy_tests::{
            in_a_process_of_its_own, Answers, Certificate, Proxy,
        };
        let name = "claude_code::gateway::forward::connection_tests::\
                    a_request_takes_the_computers_proxy_and_what_that_refuses_ends_with_its_code";
        const REFUSES: &str = "THALAMUS_TEST_PROXY_REFUSES";
        let folder = tempfile::tempdir().unwrap();
        let certificate = Certificate::new(folder.path(), &["api.anthropic.com"]);
        for (answers, refuses) in [(Answers::Connects, "0"), (Answers::Refuses(403), "1")] {
            let proxy = Proxy::start(answers, certificate.server("hello"));
            let url = proxy.url();
            let settings = [
                ("HTTPS_PROXY", &*url),
                certificate.trusted(),
                (REFUSES, refuses),
            ];
            if in_a_process_of_its_own(name, &settings) {
                assert_eq!(proxy.asked(), ["api.anthropic.com:443"]);
                continue;
            }
            let mut runtime = tokio::runtime::Builder::new_current_thread();
            let runtime = runtime.enable_all().build().unwrap();
            let upstream = Upstream::anthropic();
            let sender = Sender::new(upstream.clone()).unwrap();
            let body = Bytes::from_static(b"{}");
            let headers = HeaderMap::new();
            let sent = sender.send(Cleared(()), &upstream, "/v1/messages", headers, body);
            let answer = runtime.block_on(sent);
            if std::env::var(REFUSES).unwrap() == "0" {
                assert_eq!(answer.unwrap().status(), 200);
            } else {
                let refusal = answer.expect_err("the proxy refused");
                assert_eq!(
                    refusal.unreached,
                    Some(Unreached::Fault(Fault::ProxyRefused))
                );
                assert!(!refusal.retry);
                let place = std::env::var("HTTPS_PROXY").unwrap();
                assert!(refusal.message.contains(&place), "{refusal:?}");
            }
            return;
        }
    }
}
