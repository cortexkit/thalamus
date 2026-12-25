//! The authenticated loopback HTTP client an OpenCode server is called through.
use base64::Engine;
use bytes::Bytes;
use http_body_util::{BodyExt, Full, Limited};
use hyper::{
    body::{Body, Frame, Incoming, SizeHint},
    header, Request, Response, Uri,
};
use hyper_util::{
    client::legacy::{connect::HttpConnector, Client},
    rt::TokioExecutor,
};
use serde_json::Value;
use std::{
    io,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
    time::Duration,
};
use tokio::{
    io::{AsyncRead, ReadBuf},
    sync::{OwnedSemaphorePermit, Semaphore},
};

enum RequestBody {
    Bytes(Full<Bytes>),
    File { file: tokio::fs::File, left: u64 },
}

impl From<Vec<u8>> for RequestBody {
    fn from(bytes: Vec<u8>) -> Self {
        Self::Bytes(Full::new(Bytes::from(bytes)))
    }
}

impl Body for RequestBody {
    type Data = Bytes;
    type Error = io::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, io::Error>>> {
        match self.as_mut().get_mut() {
            Self::Bytes(body) => Pin::new(body)
                .poll_frame(cx)
                .map(|result| result.map(|frame| frame.map_err(|never| match never {}))),
            Self::File { file, left } => {
                if *left == 0 {
                    return Poll::Ready(None);
                }
                let mut bytes = [0; 64 * 1024];
                let len = (*left).min(bytes.len() as u64) as usize;
                let mut buf = ReadBuf::new(&mut bytes[..len]);
                let data = match std::task::ready!(Pin::new(file).poll_read(cx, &mut buf)) {
                    Ok(()) if buf.filled().is_empty() => Err(io::ErrorKind::UnexpectedEof.into()),
                    Ok(()) => {
                        *left -= buf.filled().len() as u64;
                        Ok(Frame::data(Bytes::copy_from_slice(buf.filled())))
                    }
                    Err(error) => Err(error),
                };
                if data.is_err() {
                    *left = 0;
                }
                Poll::Ready(Some(data))
            }
        }
    }

    fn is_end_stream(&self) -> bool {
        self.size_hint().exact() == Some(0)
    }

    fn size_hint(&self) -> SizeHint {
        match self {
            Self::Bytes(body) => body.size_hint(),
            Self::File { left, .. } => SizeHint::with_exact(*left),
        }
    }
}

/// An authenticated loopback HTTP address. Connecting grants no authority to kill the server.
/// Passwords are never debug-printed.
#[derive(Clone)]
pub struct ServerEndpoint {
    pub base_url: String,
    pub password: String,
}

/// A server reached through its holder's host-call listener. The holder alone knows the
/// server's address and password: this names the listener and a bearer token the holder
/// issued for one module instance's generation (or, with no generation, a read-only grant).
/// Mutations carry an operation ID. The holder checks it against retained records;
/// when the caller supplies the saved ID for a retry, the client sends it unchanged.
#[derive(Clone)]
pub struct HolderEndpoint {
    pub base_url: String,
    pub token: String,
    pub generation: Option<u64>,
}

impl std::fmt::Debug for HolderEndpoint {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HolderEndpoint")
            .field("base_url", &self.base_url)
            .field("generation", &self.generation)
            .finish_non_exhaustive()
    }
}

/// Test-only: the requests clients send, recorded for tests ([`recorded::session`]).
#[cfg(feature = "test-support")]
pub mod recorded;

/// The holder's request headers ([`HolderEndpoint`]).
pub mod holder_headers {
    pub const GENERATION: &str = "x-thalamus-generation";
    pub const OP: &str = "x-thalamus-op";
    pub const CONFLICT: &str = "x-thalamus-conflict";
    /// `1` if the caller does not plan to reuse the operation ID. The holder drops
    /// the record when the operation is done.
    pub const ONCE: &str = "x-thalamus-op-once";
    /// What the mutation is about in the server's own terms (an input's message id), so
    /// its outcome can be read from the server later.
    pub const SUBJECT: &str = "x-thalamus-op-subject";
    /// `true` on an answer the holder gave from an op's record rather than from the server.
    pub const REPLAYED: &str = "x-thalamus-op-replayed";
    /// `true` only on a prompt response head forwarded from the host, not a holder
    /// error or replay. Older holders omit it, so their errors remain unknown.
    pub const PROMPT_ANSWERED: &str = "x-thalamus-prompt-answered";
}

/// HTTP mutations with their own completion budgets. A session import restores an entire
/// history in one operator request; ordinary turns keep the shorter host-call bound.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Mutation {
    SessionImport,
    Other,
}

impl Mutation {
    pub const IMPORT_PATH: &str = "/api/experimental/session/import";

    pub fn for_request(method: &str, path: &str) -> Self {
        if method == "POST" && path.split('?').next() == Some(Self::IMPORT_PATH) {
            Self::SessionImport
        } else {
            Self::Other
        }
    }

    /// A timeout leaves the mutation's outcome unknown, never safe to send again.
    pub fn budget(self) -> Duration {
        match self {
            Self::SessionImport => Duration::from_secs(300),
            Self::Other => Duration::from_secs(60),
        }
    }
}

/// How many changes one client has under way at its holder. The holder has room for
/// `thalamus_holder::proxy::MUTATIONS_AT_ONCE` and refuses the next one, so further changes
/// wait here for their turn. The places left over are for stops, which never wait
/// ([`waits_for_place`]), and for changes an earlier module instance left running.
pub const CHANGES_AT_ONCE: usize = 20;

/// A place among the changes a client has under way at its holder. Whoever holds one
/// passes it to each change it sends: a change sent without it takes a place of its own,
/// and holders waiting for a second place could keep each other waiting for good.
pub struct Place {
    _permit: Option<OwnedSemaphorePermit>,
    /// Whether it was free only after a wait, so what the caller read before may be old.
    pub waited: bool,
}

/// Whether a change waits for a [`Place`]. Stopping a run and withdrawing a prompt don't:
/// a person pressing Stop must not wait behind the prompts of other sessions.
fn waits_for_place(method: &str, path: &str) -> bool {
    let withdraws = method == "DELETE" && path.contains("/inbox/");
    !(matches!(method, "GET" | "HEAD") || path.ends_with("/interrupt") || withdraws)
}

/// Why a call to the server failed.
#[derive(Debug)]
pub enum ClientError {
    Transport,
    /// The reply was larger than the reader takes in one response.
    TooLarge,
    InvalidResponse,
    /// The server holds nothing at the route (it answered 404).
    Gone,
    InvalidEndpoint,
    /// A prompt POST received response headers, but its status or body was unusable.
    /// Unlike a request with no answer, its outcome can be checked for non-forwarding.
    PromptAnswered(Box<ClientError>),
    /// The server's holder proved the request never reached the server, so it did nothing
    /// there and its outcome is known: not sent.
    NotSent(NotSent),
}

/// How a holder proved a request never reached the server ([`ClientError::NotSent`]).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NotSent {
    /// The holder's typed pre-forward refusal, independent of its diagnostic text.
    pub cause: &'static str,
    /// The earlier op whose unknown outcome kept this input from being sent, for an input
    /// the holder refused behind it. Its outcome can be read from the server by its
    /// subject, and then resolved, after which inputs to the session are sent again.
    pub blocking: Option<BlockingOp>,
    /// The holder's reason when it could not reach the server before sending.
    pub message: Option<String>,
}

/// An op the holder names in a refusal: its id and the subject it was sent with.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BlockingOp {
    pub op_id: String,
    pub subject: Option<String>,
}
impl std::fmt::Display for ClientError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if let Self::NotSent(NotSent {
            cause,
            message: Some(message),
            ..
        }) = self
        {
            return write!(f, "OpenCode client: not sent: {cause}: {message}");
        }
        write!(f, "OpenCode client: {self:?}")
    }
}
impl std::error::Error for ClientError {}

/// The largest reply [`Http::json`] takes.
const JSON_BYTES: usize = 8 * 1024 * 1024;

#[cfg(test)]
#[path = "prompt_response_tests.rs"]
mod prompt_response_tests;

pub(crate) struct Http {
    base: String,
    authorization: String,
    /// Through a holder: the generation the token is for, as its header value, or `None`
    /// for a read-only grant.
    holder: Option<Option<String>>,
    /// The places for changes ([`CHANGES_AT_ONCE`]); a server called directly has no limit.
    places: Option<Arc<Semaphore>>,
    client: Client<HttpConnector, RequestBody>,
}

/// Whether `base_url` is a loopback HTTP origin with a port and nothing else.
fn loopback_origin(base_url: &str) -> bool {
    let Ok(uri) = base_url.parse::<Uri>() else {
        return false;
    };
    uri.scheme_str() == Some("http")
        && uri
            .host()
            .is_some_and(|host| matches!(host, "127.0.0.1" | "[::1]"))
        && uri.port_u16().is_some()
        && uri.path() == "/"
        && uri.query().is_none()
}

/// The op-conflict key of a mutation at `path`: the inputs a session admits (a prompt, a
/// synthetic message, a compaction) must not run while an earlier one's outcome is unknown.
fn conflict_of(method: &str, path: &str) -> Option<String> {
    let rest = path.strip_prefix("/api/session/")?;
    let (session, action) = rest.split_once('/')?;
    (method == "POST" && matches!(action, "prompt" | "synthetic" | "compact"))
        .then(|| format!("session:{session}:input"))
}

/// The subject an input names: the message id the module chose for it, which the input's
/// body carries as `id`. Only an id the holder takes as a subject (1 to 256 visible ASCII
/// characters) is named; any other leaves the input without one.
fn subject_of(method: &str, path: &str, body: Option<&Value>) -> Option<String> {
    conflict_of(method, path)?;
    let id = body?.get("id")?.as_str()?;
    (!id.is_empty() && id.len() <= 256 && id.bytes().all(|byte| (0x21..=0x7e).contains(&byte)))
        .then(|| id.to_owned())
}

/// The op id of a mutation, and whether it is sent only this once. A durable operation
/// sent under its stored key may be sent again by this instance or a later one, so its
/// record must outlive it. An input naming its message is sent under that message's op id
/// ([`input_op_id`]), and every other mutation under a fresh random id; neither is ever
/// sent again.
fn op_id(subject: Option<&str>) -> (String, bool) {
    if let Ok(key) = KEYED_OPERATION.try_with(Clone::clone) {
        return (key, false);
    }
    match subject {
        Some(subject) => (input_op_id(subject), true),
        None => (random_op_id(), true),
    }
}

/// The op id an input naming message `subject` is sent under. The module chooses a fresh
/// message id for every input and never posts one twice, so the id is never sent again;
/// and a module whose post came back with no answer knows, from the message alone, which
/// op to read the server for and resolve.
pub fn input_op_id(subject: &str) -> String {
    format!("input-{subject}")
}

/// The session an input's op-conflict key names ([`conflict_of`]), as the server knows it.
pub fn input_session(conflict: &str) -> Option<String> {
    let encoded = conflict.strip_prefix("session:")?.strip_suffix(":input")?;
    let bytes = encoded.as_bytes();
    let mut decoded = Vec::with_capacity(bytes.len());
    let mut at = 0;
    while at < bytes.len() {
        if bytes[at] == b'%' {
            let hex = std::str::from_utf8(bytes.get(at + 1..at + 3)?).ok()?;
            decoded.push(u8::from_str_radix(hex, 16).ok()?);
            at += 3;
        } else {
            decoded.push(bytes[at]);
            at += 1;
        }
    }
    String::from_utf8(decoded).ok()
}

fn random_op_id() -> String {
    use rand::RngCore;
    let mut bytes = [0u8; 16];
    rand::rngs::OsRng.fill_bytes(&mut bytes);
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

tokio::task_local! { static KEYED_OPERATION: String; }

impl Http {
    pub(crate) fn new(endpoint: ServerEndpoint) -> Result<Self, ClientError> {
        if !loopback_origin(&endpoint.base_url) || endpoint.password.is_empty() {
            return Err(ClientError::InvalidEndpoint);
        }
        Ok(Self {
            base: endpoint.base_url.trim_end_matches('/').into(),
            authorization: format!(
                "Basic {}",
                base64::engine::general_purpose::STANDARD
                    .encode(format!("opencode:{}", endpoint.password))
            ),
            holder: None,
            places: None,
            client: Client::builder(TokioExecutor::new()).build_http(),
        })
    }

    pub(crate) fn through_holder(endpoint: HolderEndpoint) -> Result<Self, ClientError> {
        if !loopback_origin(&endpoint.base_url) || endpoint.token.is_empty() {
            return Err(ClientError::InvalidEndpoint);
        }
        Ok(Self {
            base: endpoint.base_url.trim_end_matches('/').into(),
            authorization: format!("Bearer {}", endpoint.token),
            holder: Some(endpoint.generation.map(|generation| generation.to_string())),
            places: Some(Arc::new(Semaphore::new(CHANGES_AT_ONCE))),
            client: Client::builder(TokioExecutor::new()).build_http(),
        })
    }

    /// Wait for a place among the changes under way, first come, first served.
    pub(crate) async fn place(&self) -> Place {
        let Some(places) = &self.places else {
            return Place {
                _permit: None,
                waited: false,
            };
        };
        let free = places.clone().try_acquire_owned().ok();
        let waited = free.is_none();
        let permit = match free {
            Some(permit) => permit,
            None => places
                .clone()
                .acquire_owned()
                .await
                .expect("the places are never closed"),
        };
        Place {
            _permit: Some(permit),
            waited,
        }
    }

    async fn request(
        &self,
        method: &str,
        path: &str,
        body: Option<Value>,
    ) -> Result<Response<Incoming>, ClientError> {
        let subject = subject_of(method, path, body.as_ref());
        let bytes = body
            .map(|body| serde_json::to_vec(&body))
            .transpose()
            .map_err(|_| ClientError::InvalidResponse)?
            .unwrap_or_default();
        self.request_body(method, path, bytes.into(), subject).await
    }

    async fn request_body(
        &self,
        method: &str,
        path: &str,
        body: RequestBody,
        subject: Option<String>,
    ) -> Result<Response<Incoming>, ClientError> {
        #[cfg(feature = "test-support")]
        recorded::sent(method, path);
        let mut request = Request::builder()
            .method(method)
            .uri(format!("{}{path}", self.base))
            .header(header::AUTHORIZATION, &self.authorization)
            .header(header::CONTENT_TYPE, "application/json");
        if let Some(generation) = &self.holder {
            if let Some(generation) = generation {
                request = request.header(holder_headers::GENERATION, generation);
            }
            if method != "GET" && method != "HEAD" {
                let (op, once) = op_id(subject.as_deref());
                request = request.header(holder_headers::OP, op);
                if once {
                    request = request.header(holder_headers::ONCE, "1");
                }
                if let Some(conflict) = conflict_of(method, path) {
                    request = request.header(holder_headers::CONFLICT, conflict);
                }
                if let Some(subject) = subject {
                    request = request.header(holder_headers::SUBJECT, subject);
                }
            }
        }
        let request = request
            .body(body)
            .map_err(|_| ClientError::InvalidResponse)?;
        self.client
            .request(request)
            .await
            .map_err(|_| ClientError::Transport)
    }
    pub(crate) async fn json(
        &self,
        method: &str,
        path: &str,
        body: Option<Value>,
        budget: Duration,
    ) -> Result<Option<Value>, ClientError> {
        self.json_mode(method, path, body, budget, JSON_BYTES, None)
            .await
    }

    /// [`Self::json`] for a caller that already holds a [`Place`].
    pub(crate) async fn json_in(
        &self,
        place: &Place,
        method: &str,
        path: &str,
        body: Option<Value>,
        budget: Duration,
    ) -> Result<Option<Value>, ClientError> {
        self.json_mode(method, path, body, budget, JSON_BYTES, Some(place))
            .await
    }

    /// Retry a durable host mutation under its original holder operation key. The
    /// task-local scope never changes another request sharing this HTTP client.
    pub(crate) async fn json_keyed(
        &self,
        method: &str,
        path: &str,
        body: Option<Value>,
        budget: Duration,
        key: &str,
    ) -> Result<Option<Value>, ClientError> {
        KEYED_OPERATION
            .scope(key.to_owned(), self.json(method, path, body, budget))
            .await
    }
    /// [`Self::json`] for a reply of up to `cap` bytes; a larger one is refused as
    /// [`ClientError::TooLarge`], so the caller can ask for less.
    pub(crate) async fn json_capped(
        &self,
        path: &str,
        budget: Duration,
        cap: usize,
    ) -> Result<Option<Value>, ClientError> {
        self.json_mode("GET", path, None, budget, cap, None).await
    }
    /// The response body exactly as the server sent it, for readers that must pass its
    /// rows on without re-encoding them (re-encoding would reorder an object's keys).
    /// `None` when the server answers 404; a reply over `cap` bytes is refused as
    /// [`ClientError::TooLarge`]. A failed HTTP answer is read by [`Self::refused`], as
    /// [`Self::json_sent`] reads one, so a holder's refusal that proves the request never
    /// reached the server keeps that proof. A timeout or a lost connection stays
    /// [`ClientError::Transport`], which proves nothing.
    pub(crate) async fn raw_json(
        &self,
        path: &str,
        budget: Duration,
        cap: usize,
    ) -> Result<Option<Bytes>, ClientError> {
        tokio::time::timeout(budget, async {
            let response = self.request("GET", path, None).await?;
            if response.status() == 404 {
                return Ok(None);
            }
            if !response.status().is_success() || !json_content_type(&response) {
                return Err(self.refused(response).await);
            }
            let bytes = Limited::new(response.into_body(), cap)
                .collect()
                .await
                .map_err(|error| {
                    if error.is::<http_body_util::LengthLimitError>() {
                        ClientError::TooLarge
                    } else {
                        ClientError::Transport
                    }
                })?
                .to_bytes();
            #[cfg(feature = "test-support")]
            recorded::replied("GET", path, bytes.len());
            Ok(Some(bytes))
        })
        .await
        .map_err(|_| ClientError::Transport)?
    }
    async fn json_mode(
        &self,
        method: &str,
        path: &str,
        body: Option<Value>,
        budget: Duration,
        cap: usize,
        place: Option<&Place>,
    ) -> Result<Option<Value>, ClientError> {
        let subject = subject_of(method, path, body.as_ref());
        let bytes = body
            .map(|body| serde_json::to_vec(&body))
            .transpose()
            .map_err(|_| ClientError::InvalidResponse)?
            .unwrap_or_default();
        self.json_sent(method, path, bytes.into(), budget, cap, subject, place)
            .await
    }

    /// Send already-encoded JSON without changing its object key order, with the same
    /// authentication as every other request. A mutation carries its module generation
    /// and a unique operation id, so a displaced instance cannot dispatch it twice.
    pub(crate) async fn json_bytes(
        &self,
        method: &str,
        path: &str,
        bytes: Vec<u8>,
        budget: Duration,
        cap: usize,
    ) -> Result<Option<Value>, ClientError> {
        self.json_sent(method, path, bytes.into(), budget, cap, None, None)
            .await
    }

    /// Send a private spool without reading it into memory. The exact length keeps
    /// the request's Content-Length and holder mutation headers unchanged.
    pub(crate) async fn json_file(
        &self,
        path: &str,
        file: std::fs::File,
        len: u64,
        budget: Duration,
        cap: usize,
    ) -> Result<Option<Value>, ClientError> {
        self.json_sent(
            "POST",
            path,
            RequestBody::File {
                file: tokio::fs::File::from_std(file),
                left: len,
            },
            budget,
            cap,
            None,
            None,
        )
        .await
    }

    /// [`Self::json_bytes`] naming `subject` for the holder ([`subject_of`]). A change
    /// sent without a `place` waits for one first; that wait is not part of `budget`.
    #[allow(clippy::too_many_arguments)]
    async fn json_sent(
        &self,
        method: &str,
        path: &str,
        body: RequestBody,
        budget: Duration,
        cap: usize,
        subject: Option<String>,
        place: Option<&Place>,
    ) -> Result<Option<Value>, ClientError> {
        let _own_place = if place.is_none() && waits_for_place(method, path) {
            Some(self.place().await)
        } else {
            None
        };
        let prompt =
            method == "POST" && path.starts_with("/api/session/") && path.ends_with("/prompt");
        let mut answered = false;
        let result = tokio::time::timeout(budget, async {
            let response = self.request_body(method, path, body, subject).await?;
            answered = self.holder.is_none()
                || response
                    .headers()
                    .get(holder_headers::PROMPT_ANSWERED)
                    .is_some_and(|value| value.as_bytes() == b"true");
            if response.status() == 404 {
                return if prompt {
                    Err(ClientError::Gone)
                } else {
                    Ok(None)
                };
            }
            // A route that answers with no content (OpenCode 2's deletes and commits)
            // succeeded with nothing to decode.
            if response.status() == 204 {
                return Ok(Some(Value::Null));
            }
            if !response.status().is_success() || !json_content_type(&response) {
                return Err(self.refused(response).await);
            }
            let bytes = Limited::new(response.into_body(), cap)
                .collect()
                .await
                .map_err(|error| {
                    if error.is::<http_body_util::LengthLimitError>() {
                        ClientError::TooLarge
                    } else {
                        ClientError::Transport
                    }
                })?
                .to_bytes();
            #[cfg(feature = "test-support")]
            recorded::replied(method, path, bytes.len());
            Ok(Some(
                serde_json::from_slice(&bytes).map_err(|_| ClientError::InvalidResponse)?,
            ))
        })
        .await
        .unwrap_or(Err(ClientError::Transport));
        result.map_err(|error| {
            if prompt && answered && !matches!(error, ClientError::NotSent(_)) {
                ClientError::PromptAnswered(Box::new(error))
            } else {
                error
            }
        })
    }
    /// The server-sent event stream at `path`.
    pub(crate) async fn stream_at(
        &self,
        path: &str,
        budget: Duration,
    ) -> Result<Incoming, ClientError> {
        let response = tokio::time::timeout(budget, self.request("GET", path, None))
            .await
            .map_err(|_| ClientError::Transport)??;
        if !response.status().is_success()
            || response
                .headers()
                .get(header::CONTENT_TYPE)
                .and_then(|v| v.to_str().ok())
                .and_then(|v| v.split(';').next())
                != Some("text/event-stream")
        {
            return Err(ClientError::InvalidResponse);
        }
        Ok(response.into_body())
    }

    /// What a failed answer says. Through a holder, four refusals prove the request never
    /// reached the server: an input refused behind an earlier op whose outcome is unknown
    /// (`409 blocked_by_unknown_op`, naming that op), a server the holder couldn't reach
    /// (`502 host_unreachable`), a holder with no room for another call (`503
    /// request_budget`, or `connection_limit` before it read the request), and an op id
    /// answered from a record that says it was not sent. A newer holder also marks every pre-forward refusal in a reserved header,
    /// so a refusal code this decoder doesn't know can carry the same proof. An unmarked
    /// unknown refusal proves nothing and remains [`ClientError::InvalidResponse`].
    async fn refused(&self, response: Response<Incoming>) -> ClientError {
        use thalamus_harness::ledger::not_forwarded_causes as causes;
        /// A refusal's body is a short JSON object; a longer one is no refusal of the holder.
        const REFUSAL_BYTES: usize = 64 * 1024;
        if self.holder.is_none() {
            return ClientError::InvalidResponse;
        }
        let status = response.status().as_u16();
        let not_forwarded = response
            .headers()
            .get("x-thalamus-not-forwarded")
            .is_some_and(|value| value.as_bytes() == b"true");
        let replayed = response
            .headers()
            .get(holder_headers::REPLAYED)
            .is_some_and(|value| value.as_bytes() == b"true");
        let Ok(body) = Limited::new(response.into_body(), REFUSAL_BYTES)
            .collect()
            .await
        else {
            return ClientError::InvalidResponse;
        };
        let Ok(body) = serde_json::from_slice::<Value>(&body.to_bytes()) else {
            return ClientError::InvalidResponse;
        };
        let code = body["code"].as_str().or_else(|| body["error"].as_str());
        match (status, code) {
            (409, Some("blocked_by_unknown_op")) => match body["op_id"].as_str() {
                Some(op_id) => ClientError::NotSent(NotSent {
                    cause: causes::BLOCKED,
                    blocking: Some(BlockingOp {
                        op_id: op_id.to_owned(),
                        subject: body["subject"].as_str().map(str::to_owned),
                    }),
                    message: None,
                }),
                None => ClientError::NotSent(NotSent {
                    cause: causes::BLOCKED,
                    blocking: None,
                    message: None,
                }),
            },
            (502, Some("host_unreachable")) => ClientError::NotSent(NotSent {
                cause: causes::HOST_UNREACHABLE,
                blocking: None,
                message: body["message"].as_str().map(str::to_owned),
            }),
            (503, Some("request_budget" | "connection_limit")) => ClientError::NotSent(NotSent {
                cause: causes::HOLDER_FULL,
                blocking: None,
                message: code.map(str::to_owned),
            }),
            (_, Some("not_sent")) if replayed => ClientError::NotSent(NotSent {
                cause: causes::HOST_UNREACHABLE,
                blocking: None,
                message: None,
            }),
            _ if not_forwarded => ClientError::NotSent(NotSent {
                cause: causes::NOT_FORWARDED,
                blocking: None,
                message: body["message"].as_str().map(str::to_owned),
            }),
            _ => ClientError::InvalidResponse,
        }
    }
}
fn json_content_type(response: &Response<Incoming>) -> bool {
    response
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.split(';').next())
        == Some("application/json")
}
pub(crate) fn segment(text: &str) -> String {
    text.bytes()
        .map(|b| {
            if b.is_ascii_alphanumeric() || b == b'_' || b == b'-' {
                (b as char).to_string()
            } else {
                format!("%{b:02X}")
            }
        })
        .collect()
}

#[cfg(test)]
mod keyed_interrupt_tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    #[tokio::test]
    async fn a_durable_interrupt_reuses_its_wire_key_without_leaking_it_to_normal_calls() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let mut keys = Vec::new();
            for _ in 0..3 {
                let (mut socket, _) = listener.accept().await.unwrap();
                let mut bytes = Vec::new();
                let header_end = loop {
                    let mut chunk = [0; 512];
                    let read = socket.read(&mut chunk).await.unwrap();
                    assert_ne!(read, 0);
                    bytes.extend_from_slice(&chunk[..read]);
                    assert!(bytes.len() < 8192);
                    if let Some(at) = bytes.windows(4).position(|part| part == b"\r\n\r\n") {
                        break at + 4;
                    }
                };
                let header = String::from_utf8(bytes[..header_end].to_vec())
                    .unwrap()
                    .to_lowercase();
                let key = header
                    .lines()
                    .find_map(|line| line.strip_prefix(&format!("{}: ", holder_headers::OP)))
                    .unwrap()
                    .to_owned();
                keys.push(key);
                let length: usize = header
                    .lines()
                    .find_map(|line| line.strip_prefix("content-length: "))
                    .unwrap()
                    .parse()
                    .unwrap();
                if bytes.len() < header_end + length {
                    let mut remaining = vec![0; header_end + length - bytes.len()];
                    socket.read_exact(&mut remaining).await.unwrap();
                }
                let body = br#"{"interrupted":true}"#;
                let response = format!("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",body.len());
                socket.write_all(response.as_bytes()).await.unwrap();
                socket.write_all(body).await.unwrap();
            }
            keys
        });
        let client = crate::v2::Client::through_holder(HolderEndpoint {
            base_url: format!("http://{address}"),
            token: "fixture".into(),
            generation: Some(1),
        })
        .unwrap();
        assert!(client
            .interrupt_keyed("native", "durable-stop")
            .await
            .unwrap());
        assert!(client
            .interrupt_keyed("native", "durable-stop")
            .await
            .unwrap());
        assert!(client.interrupt("native").await.unwrap());
        let keys = server.await.unwrap();
        assert_eq!(&keys[..2], &["durable-stop", "durable-stop"]);
        assert_ne!(keys[2], "durable-stop");
    }

    /// Accept `count` requests, answer each `{"data":{}}`, and hand back each request's
    /// lowercased head.
    async fn heads_of(
        listener: tokio::net::TcpListener,
        count: usize,
        body: &'static [u8],
    ) -> Vec<String> {
        let mut heads = Vec::new();
        for _ in 0..count {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut bytes = Vec::new();
            let header_end = loop {
                let mut chunk = [0; 512];
                let read = socket.read(&mut chunk).await.unwrap();
                assert_ne!(read, 0);
                bytes.extend_from_slice(&chunk[..read]);
                if let Some(at) = bytes.windows(4).position(|part| part == b"\r\n\r\n") {
                    break at + 4;
                }
            };
            let head = String::from_utf8(bytes[..header_end].to_vec())
                .unwrap()
                .to_lowercase();
            let length: usize = head
                .lines()
                .find_map(|line| line.strip_prefix("content-length: "))
                .map_or(0, |length| length.parse().unwrap());
            if bytes.len() < header_end + length {
                let mut remaining = vec![0; header_end + length - bytes.len()];
                socket.read_exact(&mut remaining).await.unwrap();
            }
            let response = format!("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n", body.len());
            socket.write_all(response.as_bytes()).await.unwrap();
            socket.write_all(body).await.unwrap();
            heads.push(head);
        }
        heads
    }

    fn header<'a>(head: &'a str, name: &str) -> Option<&'a str> {
        head.lines()
            .find_map(|line| line.strip_prefix(&format!("{name}: ")))
    }

    /// Answer one request per entry of `answers`, each a status, extra header lines and a
    /// JSON body.
    async fn answer_each(
        listener: tokio::net::TcpListener,
        answers: Vec<(u16, &'static str, Value)>,
    ) {
        for (status, extra, body) in answers {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut bytes = Vec::new();
            let header_end = loop {
                let mut chunk = [0; 512];
                let read = socket.read(&mut chunk).await.unwrap();
                assert_ne!(read, 0);
                bytes.extend_from_slice(&chunk[..read]);
                if let Some(at) = bytes.windows(4).position(|part| part == b"\r\n\r\n") {
                    break at + 4;
                }
            };
            let head = String::from_utf8_lossy(&bytes[..header_end]).to_lowercase();
            let length: usize = header(&head, "content-length").map_or(0, |l| l.parse().unwrap());
            if bytes.len() < header_end + length {
                let mut remaining = vec![0; header_end + length - bytes.len()];
                socket.read_exact(&mut remaining).await.unwrap();
            }
            let body = body.to_string();
            let response = format!("HTTP/1.1 {status} X\r\nContent-Type: application/json\r\n{extra}Content-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len());
            socket.write_all(response.as_bytes()).await.unwrap();
        }
    }

    #[tokio::test]
    async fn host_unreachable_error_text_keeps_the_holders_reason() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let reason = "Cannot assign requested address (os error 49)";
        let server = tokio::spawn(answer_each(
            listener,
            vec![(
                502,
                "",
                serde_json::json!({
                    "error": "host_unreachable", "message": reason
                }),
            )],
        ));
        let held = crate::v2::Client::through_holder(HolderEndpoint {
            base_url: format!("http://{address}"),
            token: "fixture".into(),
            generation: Some(1),
        })
        .unwrap();
        let error = held.messages("ses_1", "asc", None, 72).await.unwrap_err();
        assert!(matches!(&error, ClientError::NotSent(not_sent) if not_sent.blocking.is_none()));
        assert_eq!(
            error.to_string(),
            format!("OpenCode client: not sent: host_unreachable: {reason}")
        );
        server.await.unwrap();
    }

    #[tokio::test]
    async fn an_unknown_refusal_is_not_sent_only_with_the_holders_pre_forward_marker() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let answer = serde_json::json!({"error":"future_refusal", "message":"not admitted"});
        let server = tokio::spawn(answer_each(
            listener,
            vec![
                (409, "x-thalamus-not-forwarded: true\r\n", answer.clone()),
                (409, "", answer.clone()),
                (409, "x-thalamus-not-forwarded: true\r\n", answer),
            ],
        ));
        let held = crate::v2::Client::through_holder(HolderEndpoint {
            base_url: format!("http://{address}"),
            token: "fixture".into(),
            generation: Some(1),
        })
        .unwrap();
        let error = held
            .prompt("ses_1", serde_json::json!({"id":"msg_1"}))
            .await
            .unwrap_err();
        assert!(
            matches!(
                error,
                ClientError::NotSent(NotSent {
                    cause: thalamus_harness::ledger::not_forwarded_causes::NOT_FORWARDED,
                    ..
                })
            ),
            "{error:?}"
        );
        let old = held
            .prompt("ses_1", serde_json::json!({"id":"msg_2"}))
            .await
            .unwrap_err();
        assert!(
            matches!(old, ClientError::InvalidResponse),
            "old holders carry no proof: {old:?}"
        );
        let direct = crate::v2::Client::new(ServerEndpoint {
            base_url: format!("http://{address}"),
            password: "fixture".into(),
        })
        .unwrap();
        let untrusted = direct
            .prompt("ses_1", serde_json::json!({"id":"msg_3"}))
            .await
            .unwrap_err();
        assert!(
            matches!(untrusted, ClientError::PromptAnswered(error) if matches!(*error, ClientError::InvalidResponse))
        );
        server.await.unwrap();
    }

    /// The holder's three refusals that prove a request never reached the server read as
    /// not sent, the one behind an unknown op naming that op; every other failure proves
    /// nothing and stays an invalid response. Without a holder, no answer reads as not sent.
    #[tokio::test]
    async fn refusals_that_prove_nothing_was_sent_read_as_not_sent() {
        use serde_json::json;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let blocked = json!({"error": "blocked_by_unknown_op", "code": "blocked_by_unknown_op",
            "message": "resolve it first", "op_id": "input-msg_1", "subject": "msg_1"});
        let answers = vec![
            (409, "", blocked.clone()),
            (
                502,
                "",
                json!({"error": "host_unreachable", "message": "refused"}),
            ),
            (
                502,
                "x-thalamus-op-replayed: true\r\n",
                json!({"error": "not_sent", "op": {}}),
            ),
            (
                502,
                "",
                json!({"error": "outcome_unknown", "message": "lost"}),
            ),
            (
                409,
                "x-thalamus-op-replayed: true\r\n",
                json!({"error": "outcome_unknown"}),
            ),
            (
                409,
                "",
                json!({"error": "stale_generation", "message": "displaced"}),
            ),
            (502, "", json!({"error": "not_sent"})),
            (409, "", blocked),
        ];
        let server = tokio::spawn(answer_each(listener, answers));
        let endpoint = |generation| HolderEndpoint {
            base_url: format!("http://{address}"),
            token: "fixture".into(),
            generation,
        };
        let held = crate::v2::Client::through_holder(endpoint(Some(1))).unwrap();
        let mut seen = Vec::new();
        for _ in 0..7 {
            seen.push(
                held.prompt("ses_1", serde_json::json!({"id": "msg_2"}))
                    .await
                    .unwrap_err(),
            );
        }
        let direct = crate::v2::Client::new(ServerEndpoint {
            base_url: format!("http://{address}"),
            password: "secret".into(),
        })
        .unwrap();
        seen.push(
            direct
                .prompt("ses_1", serde_json::json!({"id": "msg_2"}))
                .await
                .unwrap_err(),
        );
        server.await.unwrap();
        let not_sent = |cause, blocking, message| {
            format!(
                "{:?}",
                ClientError::NotSent(NotSent {
                    cause,
                    blocking,
                    message
                })
            )
        };
        let invalid = "InvalidResponse".to_owned();
        assert_eq!(
            seen.iter()
                .map(|error| format!("{error:?}"))
                .collect::<Vec<_>>(),
            [
                not_sent(
                    thalamus_harness::ledger::not_forwarded_causes::BLOCKED,
                    Some(BlockingOp {
                        op_id: "input-msg_1".into(),
                        subject: Some("msg_1".into()),
                    }),
                    None
                ),
                not_sent(
                    thalamus_harness::ledger::not_forwarded_causes::HOST_UNREACHABLE,
                    None,
                    Some("refused".into())
                ),
                not_sent(
                    thalamus_harness::ledger::not_forwarded_causes::HOST_UNREACHABLE,
                    None,
                    None
                ),
                invalid.clone(),
                invalid.clone(),
                invalid.clone(),
                invalid.clone(),
                "PromptAnswered(InvalidResponse)".to_owned(),
            ]
        );
    }

    /// A mutation under a fresh op id is marked `once`, so its holder drops its record when
    /// it is done; one under a stored key is not, since that key may be sent again. An
    /// input names the message id the module chose as its subject; other mutations name
    /// none.
    #[tokio::test]
    async fn fresh_mutations_are_marked_once_and_inputs_name_their_message() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(heads_of(listener, 4, br#"{"data":{},"interrupted":true}"#));
        let client = crate::v2::Client::through_holder(HolderEndpoint {
            base_url: format!("http://{address}"),
            token: "fixture".into(),
            generation: Some(1),
        })
        .unwrap();
        client
            .prompt(
                "ses_1",
                serde_json::json!({"id": "msg_chosen", "text": "hi"}),
            )
            .await
            .unwrap();
        client.compact("ses_1", "msg_compaction").await.unwrap();
        client
            .interrupt_keyed("ses_1", "durable-stop")
            .await
            .unwrap();
        client.interrupt("ses_1").await.unwrap();
        let heads = server.await.unwrap();
        let marks = heads
            .iter()
            .map(|head| {
                (
                    header(head, holder_headers::ONCE),
                    header(head, holder_headers::SUBJECT),
                    header(head, holder_headers::CONFLICT),
                )
            })
            .collect::<Vec<_>>();
        assert_eq!(
            marks,
            [
                (Some("1"), Some("msg_chosen"), Some("session:ses_1:input")),
                (
                    Some("1"),
                    Some("msg_compaction"),
                    Some("session:ses_1:input")
                ),
                (None, None, None),
                (Some("1"), None, None),
            ]
        );
        assert_eq!(
            header(&heads[0], holder_headers::OP),
            Some("input-msg_chosen")
        );
        assert_eq!(
            header(&heads[1], holder_headers::OP),
            Some("input-msg_compaction")
        );
        assert_eq!(
            input_session(&conflict_of("POST", "/api/session/ses%2F1/prompt").unwrap()).as_deref(),
            Some("ses/1")
        );
    }
}
