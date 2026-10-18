//! The gateway's Codex lane: `/codex/` requests from Codex sessions that the Thalamus
//! harness launched, served from ChatGPT subscription accounts.
//!
//! The lane is chosen from the path before any other forwarding decision, and it
//! never falls through: nothing under `/codex/` reaches the Anthropic upstream, and
//! only this lane talks to the ChatGPT backend. One endpoint is allowed,
//! `POST /codex/v1/responses`, forwarded to `<ChatGPT base>/responses`; any other
//! path under the prefix is answered here with 404.
//!
//! Every request must belong to a live Codex-lane registration whose thread is bound
//! and admitted (`MemoryInstanceRegistry::prepare_codex`), must pass the request gate
//! below, and needs a credential from the installed [`CodexCredentialSource`].
//! Anything else is refused with a fixed public reason before any upstream byte is
//! written. The request body is forwarded as the exact bytes Codex sent: the gate
//! parses a copy for its decisions and nothing is re-serialized. Only headers change,
//! following [`outbound_headers`]. The lane never writes a capture, because its
//! requests and responses carry an account's access token and quota headers.
//!
//! With no route installed in [`CodexRouteSlot`] the lane is off, and every `/codex/`
//! request is refused with 503 rather than forwarded anywhere.

use super::*;
use crate::upstream_credential::{
    assemble_codex_headers, CodexAccess, CodexCredentialSource, CodexRequest, CredentialError,
    CODEX_DUMMY_API_KEY,
};
use serde_json::Value;

/// Every path under this prefix belongs to the Codex lane.
pub const CODEX_ROUTE_PREFIX: &str = "/codex/";
/// The one path the Codex lane forwards. Codex appends `/responses` to the
/// harness's `base_url`, `http://127.0.0.1:<port>/codex/v1`.
pub const CODEX_RESPONSES_PATH: &str = "/codex/v1/responses";
/// The ChatGPT backend's Codex base URL. This is the only place it is spelled;
/// [`CodexUpstream::default`] parses it, and a deployment may configure another
/// base with [`CodexUpstream::from_base_url`].
pub const CHATGPT_CODEX_BASE_URL: &str = "https://chatgpt.com/backend-api/codex";
/// The `originator` Codex sends when the harness launches it with
/// `clientInfo.name = "codex_cli_rs"`: the Codex CLI's own identity.
pub const CODEX_CLI_ORIGINATOR: &str = "codex_cli_rs";
/// The start of the `user-agent` that identity produces on codex-cli 0.144.0, the
/// version the harness pins and checks before launch.
pub const CODEX_USER_AGENT_PREFIX: &str = "codex_cli_rs/0.144.0 (";
/// The header the gateway adds to name the ChatGPT account the token belongs to.
pub const CHATGPT_ACCOUNT_ID_HEADER: &str = "chatgpt-account-id";
/// Codex's per-request metadata header. Its JSON names the request kind and the
/// thread, and Codex copies it byte for byte into the body's `client_metadata`.
pub const TURN_METADATA_HEADER: &str = "x-codex-turn-metadata";
/// How the last user message of a local compaction request begins on codex-cli
/// 0.144.0 with a custom provider name.
const COMPACTION_PROMPT_PREFIX: &str = "You are performing a CONTEXT CHECKPOINT COMPACTION.";
/// Substrings that make a client header name account-like. Codex sends none of them
/// on this route; a client that does is trying to pick the account itself.
const ACCOUNT_LIKE_NAME_PARTS: [&str; 6] = [
    "account",
    "chatgpt",
    "openai",
    "organization",
    "fedramp",
    "cookie",
];

/// Whether `path` belongs to the Codex lane. `/codex` itself is included so the
/// bare prefix can never be forwarded to the Anthropic upstream either.
pub fn is_codex_path(path: &str) -> bool {
    path == "/codex" || path.starts_with(CODEX_ROUTE_PREFIX)
}

/// Where the Codex lane forwards: an origin plus the backend's base path, to which
/// `/responses` is appended.
#[derive(Debug, Clone)]
pub struct CodexUpstream {
    origin: Upstream,
    base_path: String,
}

impl Default for CodexUpstream {
    fn default() -> Self {
        Self::from_base_url(CHATGPT_CODEX_BASE_URL)
            .expect("the built-in ChatGPT Codex base URL is valid")
    }
}

impl CodexUpstream {
    /// Parse `scheme://host[:port][/base/path]`. Only `https`, or `http` for hermetic
    /// tests against a loopback fake, is accepted; user info, a query or a fragment is
    /// refused because none of them belongs in a forwarding base.
    pub fn from_base_url(url: &str) -> Result<Self, String> {
        let (scheme, rest) = url
            .split_once("://")
            .ok_or_else(|| format!("Codex upstream {url:?} has no scheme"))?;
        let default_port = match scheme {
            "https" => 443,
            "http" => 80,
            _ => return Err(format!("Codex upstream {url:?} must be http or https")),
        };
        if rest.contains(['?', '#', '@']) {
            return Err(format!(
                "Codex upstream {url:?} must not carry user info, a query or a fragment"
            ));
        }
        let (authority, path) = match rest.find('/') {
            Some(split) => rest.split_at(split),
            None => (rest, ""),
        };
        let port = match authority.rsplit_once(':') {
            Some((host, port)) if !host.is_empty() => port
                .parse::<u16>()
                .ok()
                .filter(|port| *port != 0)
                .ok_or_else(|| format!("Codex upstream {url:?} has an invalid port"))?,
            Some(_) => return Err(format!("Codex upstream {url:?} has no host")),
            None if authority.is_empty() => {
                return Err(format!("Codex upstream {url:?} has no host"))
            }
            None => default_port,
        };
        Ok(Self {
            origin: Upstream {
                scheme: scheme.to_owned(),
                host: authority.to_owned(),
                port,
            },
            base_path: path.trim_end_matches('/').to_owned(),
        })
    }

    /// The origin, in the form the shared client builder takes.
    pub fn origin(&self) -> &Upstream {
        &self.origin
    }

    /// The backend URL the one allowlisted endpoint is forwarded to.
    pub fn responses_uri(&self) -> String {
        format!(
            "{}://{}{}/responses",
            self.origin.scheme, self.origin.host, self.base_path
        )
    }
}

/// The installed Codex lane: its upstream, the client that reaches it, and where its
/// credentials come from. A route without a credential source refuses every
/// request: the gateway never forwards Codex's placeholder key.
pub struct CodexRoute {
    upstream: CodexUpstream,
    client: UpstreamClient,
    credentials: Option<Arc<dyn CodexCredentialSource>>,
}

impl CodexRoute {
    /// Build the route's client with the same native-root rule as the Anthropic
    /// client: an empty trust store keeps the lane installed but refuses dispatch.
    pub fn new(
        upstream: CodexUpstream,
        credentials: Option<Arc<dyn CodexCredentialSource>>,
    ) -> Self {
        let client = build_upstream_client(upstream.origin());
        Self::with_client(upstream, client, credentials)
    }

    pub fn with_client(
        upstream: CodexUpstream,
        client: UpstreamClient,
        credentials: Option<Arc<dyn CodexCredentialSource>>,
    ) -> Self {
        Self {
            upstream,
            client,
            credentials,
        }
    }

    pub fn upstream(&self) -> &CodexUpstream {
        &self.upstream
    }
}

/// A late-filled holder for the Codex lane. Empty means the lane is off.
pub type CodexRouteSlot = Arc<std::sync::RwLock<Option<Arc<CodexRoute>>>>;

/// An empty slot: the Codex lane is off until a route is installed.
pub fn empty_codex_route_slot() -> CodexRouteSlot {
    Arc::new(std::sync::RwLock::new(None))
}

/// Serve one request on the Codex lane. Refusals are answered only after the whole
/// upload has been read, so the client receives the response instead of a reset.
pub(super) async fn forward(
    req: Request<Incoming>,
    state: &ProxyState,
) -> Result<Response<ProxyBody>, ForwardError> {
    let (parts, body) = req.into_parts();
    let body = collect_request_body_with_limits(
        body,
        request_body_limit_bytes(),
        REQUEST_BODY_READ_TIMEOUT,
    )
    .await
    .map_err(|err| ForwardError::Local(Box::new(rejected_request(err))))?;

    let route = state.codex.read().ok().and_then(|slot| slot.clone());
    let Some(route) = route else {
        return Ok(credential_refused(CredentialError::Unavailable));
    };
    if parts.method != hyper::Method::POST
        || parts.uri.path() != CODEX_RESPONSES_PATH
        || parts.uri.query().is_some()
    {
        return Ok(json_response(
            StatusCode::NOT_FOUND,
            serde_json::json!({ "error": "not found" }),
        ));
    }
    let Some(credentials) = route.credentials.clone() else {
        return Ok(credential_refused(CredentialError::Unavailable));
    };
    if let Some(reason) = route.client.unavailable_reason() {
        return Ok(overloaded_response(format!(
            "This turn was not sent. Retry later. ({reason})"
        )));
    }
    let gateway = state.credentials.read().ok().and_then(|slot| slot.clone());
    let Some(gateway) = gateway else {
        return Ok(credential_refused(CredentialError::Unavailable));
    };
    // Admission, the thread's session lock, then the gate. The request keeps the
    // lock through the streamed response, so one thread is served one request at a
    // time.
    let request = match gateway.registry.prepare_codex(&parts.headers).await {
        Ok(request) => request,
        Err(error) => return Ok(credential_refused(error)),
    };
    if let Err(error) = gate(&parts.headers, &body, request.thread_id(), request.model()) {
        return Ok(credential_refused(error));
    }
    let mut dispatch = match credentials.begin(&request, &body).await {
        Ok(dispatch) => dispatch,
        Err(error) => return Ok(credential_refused(error)),
    };
    let deadline = tokio::time::Instant::now() + upstream_response_header_timeout();
    loop {
        if let Err(error) = request.ensure_live() {
            return Ok(credential_refused(error));
        }
        let access = match dispatch.access() {
            Ok(access) => access,
            Err(error) => return Ok(credential_refused(error)),
        };
        let headers = match outbound_headers(&parts.headers, &access) {
            Ok(headers) => headers,
            Err(error) => return Ok(credential_refused(error)),
        };
        drop(access);
        let mut builder = Request::builder()
            .method(hyper::Method::POST)
            .uri(route.upstream.responses_uri());
        for (name, value) in headers.iter() {
            builder = builder.header(name, value);
        }
        builder = builder.header(
            HOST,
            HeaderValue::from_str(route.upstream.origin.host_header())
                .map_err(|e| ForwardError::Upstream(format!("build host header: {e}")))?,
        );
        // Each attempt uses the captured upload bytes, not the JSON parsed by the gate.
        let outbound = builder
            .body(Full::new(body.clone()))
            .map_err(|e| ForwardError::Upstream(format!("build upstream request: {e}")))?;
        drop(headers);
        let upstream_resp = tokio::time::timeout_at(deadline, route.client.request(outbound))
            .await
            .map_err(|_| {
                ForwardError::Upstream(
                    "upstream response headers timed out waiting on ChatGPT".into(),
                )
            })?
            .map_err(|e| ForwardError::Upstream(format!("Codex upstream request: {e}")))?;
        let (resp_parts, mut resp_body) = upstream_resp.into_parts();
        let mut prefix = std::collections::VecDeque::new();
        let mut error_body = Vec::new();
        let mut complete = false;
        // Only a small rejected answer is read for policy. A large or slow error is
        // relayed without retry; successful SSE never waits for a body read here.
        if !resp_parts.status.is_success() {
            while error_body.len() <= 65_536 {
                match tokio::time::timeout_at(deadline, resp_body.frame()).await {
                    Ok(Some(Ok(frame))) => {
                        if let Some(bytes) = frame.data_ref() {
                            error_body.extend_from_slice(bytes);
                        }
                        prefix.push_back(frame);
                    }
                    Ok(None) => {
                        complete = true;
                        break;
                    }
                    Ok(Some(Err(error))) => {
                        return Err(ForwardError::Upstream(format!(
                            "Codex error response: {error}"
                        )))
                    }
                    Err(_) => break,
                }
            }
        }
        let retry = dispatch
            .response(
                resp_parts.status.as_u16(),
                &resp_parts.headers,
                complete.then_some(error_body.as_slice()),
            )
            .await;
        match retry {
            Ok(true) if tokio::time::Instant::now() < deadline => continue,
            Err(error) => return Ok(credential_refused(error)),
            _ => {}
        }
        if let Ok(mut sink) = state.failure.lock() {
            sink.ok();
        }
        let mut response = Response::builder().status(resp_parts.status);
        let nominated = connection_nominated_headers(&resp_parts.headers);
        for (name, value) in resp_parts.headers.iter() {
            if !should_strip_response_header(name.as_str(), &nominated) {
                response = response.header(name, value);
            }
        }
        return response
            .body(ProxyBody::Codex(Box::new(CodexBody {
                inner: resp_body,
                prefix,
                dispatch,
                _request: request,
            })))
            .map_err(|e| ForwardError::Upstream(format!("build client response: {e}")));
    }
}

/// The header plan for an admitted request. Codex's credential headers (the
/// placeholder bearer), the launch token, hop-by-hop and Connection-nominated
/// headers, `host`, `content-length` and the local plugin secret are removed; then
/// exactly one `authorization: Bearer <access token>` and one `chatgpt-account-id`
/// are appended, both marked sensitive. Every other header Codex sent is forwarded
/// unchanged and in order. The gateway never adds identity, session or beta headers.
fn outbound_headers(
    incoming: &HeaderMap,
    access: &CodexAccess,
) -> Result<HeaderMap, CredentialError> {
    let account = access.account_id.as_bytes();
    if account.is_empty() || !account.iter().all(u8::is_ascii_graphic) {
        return Err(CredentialError::AccountMismatch);
    }
    let mut headers =
        assemble_codex_headers(&without_plugin_secret(incoming), &access.access_token)?;
    let mut value =
        HeaderValue::from_bytes(account).map_err(|_| CredentialError::AccountMismatch)?;
    value.set_sensitive(true);
    headers.append(CHATGPT_ACCOUNT_ID_HEADER, value);
    Ok(headers)
}

/// The incoming headers, in order, without the local plugin secret, which is a
/// credential for this gateway and never leaves the machine.
fn without_plugin_secret(incoming: &HeaderMap) -> HeaderMap {
    let mut headers = HeaderMap::new();
    for (name, value) in incoming {
        if name.as_str() != crate::plugin_auth::PLUGIN_SECRET_HEADER {
            headers.append(name, value.clone());
        }
    }
    headers
}

/// The value of `name` when the request carries it exactly once.
fn exactly_one<'a>(headers: &'a HeaderMap, name: &str) -> Option<&'a HeaderValue> {
    let mut values = headers.get_all(name).iter();
    let first = values.next()?;
    values.next().is_none().then_some(first)
}

fn is_account_like(name: &str) -> bool {
    ACCOUNT_LIKE_NAME_PARTS
        .iter()
        .any(|part| name.contains(part))
}

fn item_type(item: &Value) -> Option<&str> {
    item.get("type").and_then(Value::as_str)
}

/// The text a user message starts with: a plain string, or its first `input_text`
/// part.
fn user_text(item: &Value) -> Option<&str> {
    match item.get("content")? {
        Value::String(text) => Some(text),
        Value::Array(parts) => parts
            .iter()
            .find(|part| item_type(part) == Some("input_text"))
            .and_then(|part| part.get("text"))
            .and_then(Value::as_str),
        _ => None,
    }
}

/// The request gate: what an admitted request must look like before a credential is
/// attached. It checks Codex's identity pair, the placeholder bearer, that no client
/// header picks an account, the content framing, the chaining fields, the model the
/// launch registered, the thread named in Codex's metadata, and that the metadata's
/// request kind agrees with the body. A failure is refused, never repaired: the
/// gateway does not author any of these values.
///
/// The body is parsed here for decisions only; the parsed value is dropped and the
/// original bytes are what go upstream.
fn gate(
    headers: &HeaderMap,
    body: &[u8],
    thread_id: &str,
    model: &str,
) -> Result<(), CredentialError> {
    let refused = || CredentialError::CodexRequestRefused;
    let header_is = |name: &str, expected: &[u8]| {
        exactly_one(headers, name).is_some_and(|value| value.as_bytes() == expected)
    };
    let dummy_bearer = format!("Bearer {CODEX_DUMMY_API_KEY}");
    if !header_is("originator", CODEX_CLI_ORIGINATOR.as_bytes())
        || !exactly_one(headers, "user-agent").is_some_and(|value| {
            value
                .as_bytes()
                .starts_with(CODEX_USER_AGENT_PREFIX.as_bytes())
        })
        || !header_is("authorization", dummy_bearer.as_bytes())
        || headers.contains_key("x-api-key")
        || headers.keys().any(|name| is_account_like(name.as_str()))
        || !header_is("content-type", b"application/json")
        || headers.contains_key("content-encoding")
    {
        return Err(refused());
    }
    let request: Value = serde_json::from_slice(body).map_err(|_| refused())?;
    let request = request.as_object().ok_or_else(refused)?;
    if request.get("store") != Some(&Value::Bool(false))
        || request.get("stream") != Some(&Value::Bool(true))
        || request.contains_key("previous_response_id")
        || request.contains_key("conversation")
        || request.get("model").and_then(Value::as_str) != Some(model)
    {
        return Err(refused());
    }
    let input = request
        .get("input")
        .and_then(Value::as_array)
        .ok_or_else(refused)?;
    if input
        .iter()
        .any(|item| item_type(item) == Some("item_reference"))
    {
        return Err(refused());
    }
    let metadata_text = exactly_one(headers, TURN_METADATA_HEADER)
        .and_then(|value| std::str::from_utf8(value.as_bytes()).ok())
        .ok_or_else(refused)?;
    let metadata: Value = serde_json::from_str(metadata_text).map_err(|_| refused())?;
    if metadata.get("session_id").and_then(Value::as_str) != Some(thread_id)
        || metadata.get("thread_id").and_then(Value::as_str) != Some(thread_id)
        || request
            .get("client_metadata")
            .and_then(|meta| meta.get(TURN_METADATA_HEADER))
            .and_then(Value::as_str)
            != Some(metadata_text)
    {
        return Err(refused());
    }
    let tools = request
        .get("tools")
        .and_then(Value::as_array)
        .ok_or_else(refused)?;
    let triggers_compaction = input
        .iter()
        .any(|item| item_type(item) == Some("compaction_trigger"));
    let kind_holds = match metadata.get("request_kind").and_then(Value::as_str) {
        Some("turn") => !tools.is_empty() && !triggers_compaction,
        Some("compaction") => match metadata
            .get("compaction")
            .and_then(|compaction| compaction.get("implementation"))
            .and_then(Value::as_str)
        {
            // A local summary request: no tools, and Codex's checkpoint prompt as the
            // last user message.
            Some("responses") => {
                tools.is_empty()
                    && request.get("parallel_tool_calls") == Some(&Value::Bool(false))
                    && !triggers_compaction
                    && input
                        .iter()
                        .rev()
                        .find(|item| item.get("role").and_then(Value::as_str) == Some("user"))
                        .and_then(user_text)
                        .is_some_and(|text| text.starts_with(COMPACTION_PROMPT_PREFIX))
            }
            // Remote compaction: the history ends with Codex's trigger item.
            Some("responses_compaction_v2") => {
                input.last().and_then(item_type) == Some("compaction_trigger")
            }
            _ => false,
        },
        _ => false,
    };
    if !kind_holds {
        return Err(refused());
    }
    Ok(())
}

/// The streamed response body of one Codex exchange. It owns the admitted request,
/// so the thread's session lock is held until the body is finished or dropped.
pub struct CodexBody {
    inner: Incoming,
    prefix: std::collections::VecDeque<Frame<Bytes>>,
    dispatch: Box<dyn crate::upstream_credential::CodexDispatch>,
    _request: CodexRequest,
}

impl Body for CodexBody {
    type Data = Bytes;
    type Error = String;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        let this = self.get_mut();
        let frame = if let Some(frame) = this.prefix.pop_front() {
            Poll::Ready(Some(Ok(frame)))
        } else {
            Pin::new(&mut this.inner)
                .poll_frame(cx)
                .map_err(|error| error.to_string())
        };
        if let Poll::Ready(Some(Ok(frame))) = &frame {
            if let Some(data) = frame.data_ref() {
                this.dispatch.stream_chunk(data);
            }
        }
        frame
    }

    fn is_end_stream(&self) -> bool {
        self.prefix.is_empty() && self.inner.is_end_stream()
    }

    fn size_hint(&self) -> hyper::body::SizeHint {
        let mut hint = self.inner.size_hint();
        let prefix: u64 = self
            .prefix
            .iter()
            .filter_map(|f| f.data_ref())
            .map(|b| b.len() as u64)
            .sum();
        hint.set_lower(hint.lower().saturating_add(prefix));
        if let Some(upper) = hint.upper() {
            hint.set_upper(upper.saturating_add(prefix));
        }
        hint
    }
}
