//! The holder's host-call listener: the one way a module instance calls a host that has an
//! HTTP control listener (the shared OpenCode 2 server).
//!
//! Only the holder knows the host's address and password. A module instance gets this
//! listener's address and a bearer token in its `welcome`; the token is good for that
//! instance's generation alone, and every request also names the generation it was made
//! for ([`GENERATION_HEADER`]). The holder adjusts headers for the two connections and
//! adds the host's password upstream. When it forwards a request and an answer, it
//! streams their bodies without re-encoding them.
//!
//! - **Reads** (`GET`, `HEAD`) are forwarded. When a newer instance attaches, the displaced
//!   instance's reads still open are cancelled: their connection to the host closes, so the
//!   host sees its caller gone, and their answers stop.
//! - **Mutations** (every other method) carry an op id ([`OP_HEADER`]), and one without is
//!   refused. Each is kept as an op record, as the control protocol's `mutate` keeps one
//!   (for as long as [`super::ops`] says):
//!   `done` with the host's answer, `done` with `not_sent` when it never reached the host,
//!   or `unknown` when it may have taken effect and its answer is lost. A repeated op id
//!   is not resent while its record is kept; work naming the conflict key
//!   ([`CONFLICT_HEADER`]) of an `unknown` op is refused until the instance resolves it. A
//!   mutation runs on to its end on its own task, so a caller that gives up, or an instance
//!   that is displaced, never cuts an op short.
//! - A request from a displaced generation, or with a token the holder never issued, is
//!   refused before the host sees anything. Before refusing, the listener tries to drain
//!   the request body within byte and time limits. It uses a smaller limit and closes
//!   the connection for requests without a proven grant or without a mutation reservation.
//!
//! A reader outside any module instance (an offline command) asks for a read-only grant on
//! the control protocol (`read_grant`); it may read, never mutate, and its grant and its
//! reads end when the connection that asked for it closes.

use super::host_calls::{CallError, Connection, HostControl};
use super::limits;
use super::process::Holder;
use super::protocol::{code, OpRecord, OpState};
use bytes::Bytes;
use http_body_util::{BodyExt, Full, Limited};
use hyper::body::{Body, Frame, Incoming, SizeHint};
use hyper::{header, Request, Response, StatusCode};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::Duration;

/// The generation a request is made for.
pub const GENERATION_HEADER: &str = "x-thalamus-generation";
/// A mutation's op id.
pub const OP_HEADER: &str = "x-thalamus-op";
/// What a mutation does, so a reused op id asking for something else is refused. Absent,
/// the method and path stand for it.
pub const FINGERPRINT_HEADER: &str = "x-thalamus-fingerprint";
/// Work that must not run while an earlier op naming the same key is `unknown`.
pub const CONFLICT_HEADER: &str = "x-thalamus-conflict";
/// Set on an answer taken from an op record rather than from the host just now.
pub const REPLAYED_HEADER: &str = "x-thalamus-op-replayed";
/// The holder refused before admitting or forwarding this request, for any reason.
pub const NOT_FORWARDED_HEADER: &str = "x-thalamus-not-forwarded";
/// `1` on a mutation whose op id the sender never sends again
/// ([`super::protocol::OpRecord::once`]). Absent, the op is keyed.
pub const ONCE_HEADER: &str = "x-thalamus-op-once";
/// What a mutation is about in the host's own terms ([`super::protocol::OpRecord::subject`]):
/// 1 to [`SUBJECT_BYTES`] visible ASCII characters.
pub const SUBJECT_HEADER: &str = "x-thalamus-op-subject";
/// The longest subject a mutation may name.
pub const SUBJECT_BYTES: usize = 256;

/// How much of a mutation's answer its op record keeps. A longer answer still reaches the
/// caller whole; the record keeps its status and notes the body as too long.
pub const OP_ANSWER_BYTES: usize = 1 << 20;

/// How much of a refused request's body is read, and for how long, before the refusal.
const REFUSED_BODY_BYTES: usize = 16 << 20;
const REFUSED_BODY_WITHIN: Duration = Duration::from_secs(10);
/// The same for a request that hasn't shown a grant: anyone on this machine can send one,
/// so the holder reads only a little of it, and closes the connection after answering.
const UNPROVEN_BODY_BYTES: usize = 4 << 10;
const UNPROVEN_BODY_WITHIN: Duration = Duration::from_secs(1);

// Reads can arrive in a burst (for example on replay); they already have a separate
// upstream pool. Mutations can outlive their caller's socket and need their own budget.
const CONNECTIONS: usize = 256;
const MUTATION_SLOTS: usize = 32;
const MUTATION_FRAMES: usize = 2;
const MUTATION_BYTES: usize = OP_ANSWER_BYTES + (MUTATION_FRAMES + 3) * limits::HTTP_BUFFER_BYTES;
const MUTATION_BYTE_BUDGET: usize = 32 << 20;
/// How many mutations fit at one time; the next one is refused. A caller with more to send
/// keeps them waiting on its own side.
pub const MUTATIONS_AT_ONCE: usize = if MUTATION_BYTE_BUDGET / MUTATION_BYTES < MUTATION_SLOTS {
    MUTATION_BYTE_BUDGET / MUTATION_BYTES
} else {
    MUTATION_SLOTS
};

/// How many displaced generations' tokens the holder remembers, so a request carrying one
/// is told its generation is stale rather than that it was never admitted.
const RETIRED_TOKENS: usize = 16;

/// Where a module instance, or a reader, makes its host calls.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProxyGrant {
    /// `http://127.0.0.1:<port>`.
    pub endpoint: String,
    pub token: String,
}

impl std::fmt::Debug for ProxyGrant {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ProxyGrant")
            .field("endpoint", &self.endpoint)
            .field("token", &"<redacted>")
            .finish()
    }
}

type BoxError = Box<dyn std::error::Error + Send + Sync>;

/// The body of every answer this listener gives.
pub(crate) struct ProxyBody(Pin<Box<dyn Body<Data = Bytes, Error = BoxError> + Send>>);

impl Body for ProxyBody {
    type Data = Bytes;
    type Error = BoxError;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, BoxError>>> {
        self.0.as_mut().poll_frame(cx)
    }

    fn is_end_stream(&self) -> bool {
        self.0.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        self.0.size_hint()
    }
}

impl ProxyBody {
    fn full(bytes: Vec<u8>) -> Self {
        Self(Box::pin(
            Full::new(Bytes::from(bytes)).map_err(|never| match never {}),
        ))
    }

    /// The host's answer, passed through as it arrives, holding the call's connection to
    /// the host open until the answer is read or dropped.
    fn forwarded(body: Incoming, connection: Connection) -> Self {
        let mut guarded = Guarded {
            body,
            connection: Some(connection),
        };
        // An answer with no body (a `HEAD`, a `204`) is whole already, and may never be
        // polled: hyper sends it without reading the body.
        if guarded.body.is_end_stream() {
            guarded.release();
        }
        Self(Box::pin(guarded))
    }

    /// Frames handed over by a mutation's own task.
    fn channel(frames: tokio::sync::mpsc::Receiver<Result<Frame<Bytes>, BoxError>>) -> Self {
        Self(Box::pin(Channel(frames)))
    }
}

/// A forwarded answer's body together with the connection it arrives on.
///
/// The connection is released for the next read only once the body has given its last
/// frame. Until then it is held here, and if the caller leaves first (its connection to
/// the holder closes, so hyper drops this body unread), the connection is dropped with it
/// and closes: the host sees its caller gone, as it did when every call had a connection
/// of its own.
struct Guarded {
    body: Incoming,
    connection: Option<Connection>,
}

impl Guarded {
    fn release(&mut self) {
        if let Some(connection) = self.connection.take() {
            connection.release();
        }
    }
}

impl Body for Guarded {
    type Data = Bytes;
    type Error = BoxError;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, BoxError>>> {
        let polled = Pin::new(&mut self.body)
            .poll_frame(cx)
            .map_err(|error| Box::new(error) as BoxError);
        // The last frame: either the end itself, or a frame after which the body knows it
        // is over (an answer of known length), when hyper stops polling without waiting
        // for the end. A failed body is never released; its connection closes on drop.
        let ended = match &polled {
            Poll::Ready(None) => true,
            Poll::Ready(Some(Ok(_))) => self.body.is_end_stream(),
            _ => false,
        };
        if ended {
            self.release();
        }
        polled
    }

    fn is_end_stream(&self) -> bool {
        self.body.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        self.body.size_hint()
    }
}

struct Channel(tokio::sync::mpsc::Receiver<Result<Frame<Bytes>, BoxError>>);

impl Body for Channel {
    type Data = Bytes;
    type Error = BoxError;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, BoxError>>> {
        self.0.poll_recv(cx)
    }
}

/// Who a request comes from.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Caller {
    /// The module instance attached at this generation.
    Instance(u64),
    /// A reader holding this read-only grant.
    Reader(u64),
}

#[derive(Default)]
struct Grants {
    /// The attached generation and the token issued to it.
    current: Option<(u64, String)>,
    /// Tokens of displaced generations, newest last.
    retired: Vec<(u64, String)>,
    /// Read-only grants, by grant id.
    readers: BTreeMap<u64, String>,
    next_reader: u64,
    #[cfg(feature = "test-support")]
    test_reader: Option<ProxyGrant>,
    /// Reads in flight, by who made them, so they can be cancelled.
    reads: Vec<(Caller, tokio::task::AbortHandle)>,
}

pub(super) struct Proxy {
    pub endpoint: String,
    grants: Mutex<Grants>,
    mutations: limits::Budget,
}

impl Proxy {
    pub(super) fn new(endpoint: String) -> Self {
        Self {
            endpoint,
            grants: Mutex::new(Grants::default()),
            mutations: limits::Budget::new(MUTATION_SLOTS, MUTATION_BYTE_BUDGET),
        }
    }

    fn grants(&self) -> std::sync::MutexGuard<'_, Grants> {
        self.grants.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// Issue the token for the instance now attached at `generation`. The displaced
    /// generation's token is retired, and its reads still in flight are cancelled.
    pub(super) fn grant(&self, generation: u64) -> ProxyGrant {
        #[cfg(all(unix, feature = "test-support", debug_assertions))]
        super::grant_witness::revoke();
        let token = super::secret::random_hex(32);
        let mut grants = self.grants();
        if let Some(previous) = grants.current.replace((generation, token.clone())) {
            if previous.0 != generation {
                grants.retired.push(previous);
                let excess = grants.retired.len().saturating_sub(RETIRED_TOKENS);
                grants.retired.drain(..excess);
            }
        }
        grants.reads.retain(|(caller, read)| {
            let displaced = matches!(caller, Caller::Instance(made) if *made < generation);
            if displaced {
                read.abort();
            }
            !displaced && !read.is_finished()
        });
        let grant = ProxyGrant {
            endpoint: self.endpoint.clone(),
            token,
        };
        #[cfg(all(unix, feature = "test-support", debug_assertions))]
        super::grant_witness::publish(generation, &grant);
        grant
    }

    /// A read-only grant and its id, for [`Self::revoke_reader`].
    pub(super) fn grant_reader(&self) -> (u64, ProxyGrant) {
        let token = super::secret::random_hex(32);
        let mut grants = self.grants();
        grants.next_reader += 1;
        let id = grants.next_reader;
        grants.readers.insert(id, token.clone());
        (
            id,
            ProxyGrant {
                endpoint: self.endpoint.clone(),
                token,
            },
        )
    }

    /// The conformance tests' single read grant survives attachment generations, but
    /// exists only in this holder's memory. Retries cannot allocate more grants.
    #[cfg(feature = "test-support")]
    pub(super) fn grant_reader_for_test(&self) -> ProxyGrant {
        let mut grants = self.grants();
        if let Some(grant) = &grants.test_reader {
            return grant.clone();
        }
        let grant = ProxyGrant {
            endpoint: self.endpoint.clone(),
            token: super::secret::random_hex(32),
        };
        grants.next_reader += 1;
        let id = grants.next_reader;
        grants.readers.insert(id, grant.token.clone());
        grants.test_reader = Some(grant.clone());
        grant
    }

    /// End read-only grant `id` and cancel its reads in flight.
    pub(super) fn revoke_reader(&self, id: u64) {
        let mut grants = self.grants();
        grants.readers.remove(&id);
        grants.reads.retain(|(caller, read)| {
            let revoked = *caller == Caller::Reader(id);
            if revoked {
                read.abort();
            }
            !revoked && !read.is_finished()
        });
    }

    /// Who `token`, made for `generation`, belongs to. Every token is compared in constant
    /// time. A displaced generation's token is refused as stale.
    fn caller(&self, token: &str, generation: Option<u64>) -> Result<Caller, Refusal> {
        let grants = self.grants();
        let same = super::secret::same_secret;
        if let Some((current, issued)) = &grants.current {
            if same(issued, token) {
                return match generation {
                    Some(generation) if generation == *current => Ok(Caller::Instance(*current)),
                    _ => Err(Refusal::stale(format!(
                        "the token is generation {current}'s; the request names {generation:?}"
                    ))),
                };
            }
        }
        if let Some((retired, _)) = grants
            .retired
            .iter()
            .find(|(_, issued)| same(issued, token))
        {
            return Err(Refusal::stale(format!(
                "generation {retired} was displaced by a newer instance"
            )));
        }
        if generation.is_none() {
            if let Some((id, _)) = grants
                .readers
                .iter()
                .find(|(_, issued)| same(issued, token))
            {
                return Ok(Caller::Reader(*id));
            }
        }
        Err(Refusal {
            status: StatusCode::UNAUTHORIZED,
            code: code::UNAUTHORIZED,
            message: "no grant matches the token".into(),
        })
    }

    /// Track a read in flight under `caller`, unless that caller was displaced or revoked
    /// meanwhile, in which case the read ends now.
    fn track(&self, caller: Caller, read: tokio::task::AbortHandle) {
        let mut grants = self.grants();
        let still = match caller {
            Caller::Instance(generation) => {
                grants.current.as_ref().map(|(current, _)| *current) == Some(generation)
            }
            Caller::Reader(id) => grants.readers.contains_key(&id),
        };
        if !still {
            read.abort();
            return;
        }
        grants.reads.retain(|(_, read)| !read.is_finished());
        grants.reads.push((caller, read));
    }
}

#[cfg(all(unix, feature = "test-support", debug_assertions))]
impl Drop for Proxy {
    fn drop(&mut self) {
        super::grant_witness::revoke();
    }
}

/// A request refused before it reached the host.
struct Refusal {
    status: StatusCode,
    code: &'static str,
    message: String,
}

impl Refusal {
    fn stale(message: String) -> Self {
        Self {
            status: StatusCode::CONFLICT,
            code: code::STALE_GENERATION,
            message,
        }
    }

    fn answer(self) -> Response<ProxyBody> {
        not_forwarded_answer(json_answer(
            self.status,
            &serde_json::json!({"error": self.code, "message": self.message}),
        ))
    }
}

fn not_forwarded_answer(mut response: Response<ProxyBody>) -> Response<ProxyBody> {
    response.headers_mut().insert(
        NOT_FORWARDED_HEADER,
        header::HeaderValue::from_static("true"),
    );
    response
}

fn json_answer(status: StatusCode, body: &serde_json::Value) -> Response<ProxyBody> {
    let mut response = Response::new(ProxyBody::full(body.to_string().into_bytes()));
    *response.status_mut() = status;
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        header::HeaderValue::from_static("application/json"),
    );
    response
}

/// Read the refused request's body (bounded), then answer the refusal.
async fn refuse(body: Incoming, refusal: Refusal) -> Response<ProxyBody> {
    drain(body).await;
    refusal.answer()
}

/// Refuse a request that hasn't shown a grant. Its body is read only to its first
/// [`UNPROVEN_BODY_BYTES`], so a client still writing a small upload sees the answer rather
/// than a reset (as macOS shows it), and the connection is closed after the answer, so the
/// rest of a large one is never read or kept.
async fn refuse_unproven(body: Incoming, refusal: Refusal) -> Response<ProxyBody> {
    let _ = tokio::time::timeout(UNPROVEN_BODY_WITHIN, discard(body, UNPROVEN_BODY_BYTES)).await;
    let mut answer = refusal.answer();
    answer.headers_mut().insert(
        header::CONNECTION,
        header::HeaderValue::from_static("close"),
    );
    answer
}

/// Read a request's body that won't be sent, bounded, so the caller isn't reset while
/// it is still writing.
async fn drain(body: Incoming) {
    let _ = tokio::time::timeout(REFUSED_BODY_WITHIN, discard(body, REFUSED_BODY_BYTES)).await;
}

async fn discard(body: Incoming, bytes: usize) {
    let mut body = Limited::new(body, bytes);
    while let Some(Ok(_)) = body.frame().await {}
}

/// A subject header's text, when it is 1 to [`SUBJECT_BYTES`] visible ASCII characters.
fn valid_subject(value: &[u8]) -> Option<String> {
    let visible = |byte: &u8| (0x21..=0x7e).contains(byte);
    (!value.is_empty() && value.len() <= SUBJECT_BYTES && value.iter().all(visible))
        .then(|| String::from_utf8_lossy(value).into_owned())
}

/// The answer to a mutation the holder refused to admit. A refusal behind an `unknown` op
/// names that op (`op_id`, and its `subject` or null), so the instance can read from the
/// host what it did and resolve it; `error` carries the code too, as every other refusal
/// of this listener does.
fn admission_refused(refusal: super::ops::OpRefusal) -> Response<ProxyBody> {
    let mut body = serde_json::json!({
        "error": refusal.code,
        "code": refusal.code,
        "message": refusal.message,
    });
    if let Some((op_id, subject)) = refusal.blocking {
        body["op_id"] = serde_json::Value::String(op_id);
        body["subject"] = subject.map_or(serde_json::Value::Null, serde_json::Value::String);
    }
    not_forwarded_answer(json_answer(StatusCode::CONFLICT, &body))
}

/// Headers that belong to one connection, or to the holder, and are never passed on.
fn hop_by_hop(name: &header::HeaderName) -> bool {
    name == header::CONNECTION
        || name == header::TRANSFER_ENCODING
        || name == header::CONTENT_LENGTH
        || name == header::HOST
        || name == header::AUTHORIZATION
        || name == header::UPGRADE
        || name == header::TE
        || name == header::TRAILER
        || name.as_str() == "keep-alive"
        || name.as_str() == "proxy-connection"
        || name.as_str().starts_with("x-thalamus-")
}

/// The request headers passed on to the host.
fn passed_on(headers: &header::HeaderMap) -> Vec<(header::HeaderName, header::HeaderValue)> {
    headers
        .iter()
        .filter(|(name, _)| !hop_by_hop(name))
        .map(|(name, value)| (name.clone(), value.clone()))
        .collect()
}

/// The host's answer head, as the caller receives it.
fn answer_head(
    status: StatusCode,
    headers: &header::HeaderMap,
    body: ProxyBody,
    prompt: bool,
) -> Response<ProxyBody> {
    let mut response = Response::new(body);
    *response.status_mut() = status;
    for (name, value) in headers {
        if !hop_by_hop(name) {
            response.headers_mut().append(name.clone(), value.clone());
        }
    }
    if prompt {
        // This marker reaches only the module's prompt caller. Reads, holder-made
        // failures and replays must not claim that the host answered a live POST.
        response.headers_mut().insert(
            thalamus_harness_opencode::http::holder_headers::PROMPT_ANSWERED,
            header::HeaderValue::from_static("true"),
        );
    }
    response
}

fn text_header<'a>(headers: &'a header::HeaderMap, name: &str) -> Option<&'a str> {
    headers.get(name).and_then(|value| value.to_str().ok())
}

pub(super) async fn handle(
    request: Request<Incoming>,
    holder: Arc<Holder>,
    proxy: Arc<Proxy>,
) -> Result<Response<ProxyBody>, std::convert::Infallible> {
    let (parts, body) = request.into_parts();
    let token = text_header(&parts.headers, header::AUTHORIZATION.as_str())
        .and_then(|value| value.strip_prefix("Bearer "))
        .unwrap_or_default();
    let generation = match text_header(&parts.headers, GENERATION_HEADER) {
        None => None,
        Some(text) => match text.parse::<u64>() {
            Ok(generation) => Some(generation),
            Err(_) => {
                return Ok(refuse_unproven(
                    body,
                    Refusal {
                        status: StatusCode::BAD_REQUEST,
                        code: code::BAD_REQUEST,
                        message: format!("{GENERATION_HEADER} is not a number"),
                    },
                )
                .await)
            }
        },
    };
    let caller = match proxy.caller(token, generation) {
        Ok(caller) => caller,
        Err(refusal) if refusal.status == StatusCode::UNAUTHORIZED => {
            return Ok(refuse_unproven(body, refusal).await)
        }
        Err(refusal) => return Ok(refuse(body, refusal).await),
    };
    let Some(control) = holder.control().cloned() else {
        return Ok(refuse(
            body,
            Refusal {
                status: StatusCode::SERVICE_UNAVAILABLE,
                code: code::HOST_UNREACHABLE,
                message: "this host takes no calls".into(),
            },
        )
        .await);
    };
    let path = parts
        .uri
        .path_and_query()
        .map_or_else(|| "/".to_owned(), ToString::to_string);
    let method = parts.method.as_str().to_owned();
    let headers = passed_on(&parts.headers);
    if parts.method == hyper::Method::GET || parts.method == hyper::Method::HEAD {
        #[cfg(all(unix, feature = "test-support", debug_assertions))]
        if let Caller::Instance(generation) = caller {
            super::request_recorder::record(generation, &method, &path);
        }
        return Ok(read(&control, &proxy, caller, &method, &path, &headers, body).await);
    }
    let Caller::Instance(generation) = caller else {
        return Ok(refuse(
            body,
            Refusal {
                status: StatusCode::FORBIDDEN,
                code: code::READ_ONLY,
                message: "a read-only grant can't change the host".into(),
            },
        )
        .await);
    };
    // Fenced like the control protocol's mutations: only the generation attached now.
    if let Err((code, message)) = holder.fence(generation) {
        return Ok(refuse(
            body,
            Refusal {
                status: StatusCode::CONFLICT,
                code,
                message,
            },
        )
        .await);
    }
    let Some(op_id) = text_header(&parts.headers, OP_HEADER).map(str::to_owned) else {
        return Ok(refuse(
            body,
            Refusal {
                status: StatusCode::BAD_REQUEST,
                code: code::MISSING_OP,
                message: format!("a mutation carries its op id in {OP_HEADER}"),
            },
        )
        .await);
    };
    let fingerprint = text_header(&parts.headers, FINGERPRINT_HEADER)
        .map_or_else(|| format!("{method} {path}"), str::to_owned);
    let conflict = text_header(&parts.headers, CONFLICT_HEADER).map(str::to_owned);
    let once = text_header(&parts.headers, ONCE_HEADER) == Some("1");
    let subject = match parts.headers.get(SUBJECT_HEADER) {
        None => None,
        Some(value) => match valid_subject(value.as_bytes()) {
            Some(subject) => Some(subject),
            None => {
                return Ok(refuse(
                    body,
                    Refusal {
                        status: StatusCode::BAD_REQUEST,
                        code: code::BAD_REQUEST,
                        message: format!(
                            "{SUBJECT_HEADER} is 1 to {SUBJECT_BYTES} visible ASCII characters"
                        ),
                    },
                )
                .await)
            }
        },
    };
    let Some(reservation) = proxy.mutations.reserve(MUTATION_BYTES) else {
        return Ok(refuse_unproven(
            body,
            Refusal {
                status: StatusCode::SERVICE_UNAVAILABLE,
                code: code::REQUEST_BUDGET,
                message: "the host-call listener has no free mutation slots or bytes".into(),
            },
        )
        .await);
    };
    match holder.admit_op(&op_id, fingerprint, conflict, once, subject) {
        Err(refusal) => {
            drain(body).await;
            Ok(admission_refused(refusal))
        }
        Ok(false) => {
            // Wait for the earlier op without resending it. A completed `once` op may
            // already have discarded its record.
            drain(body).await;
            Ok(match holder.settled(&op_id).await {
                Some(op) => from_record(op),
                None => json_answer(
                    StatusCode::CONFLICT,
                    &serde_json::json!({
                        "error": code::NO_SUCH_OP,
                        "message": format!("op {op_id} was sent once and is done; its record is gone"),
                    }),
                ),
            })
        }
        Ok(true) => Ok(mutate(
            holder,
            control,
            (op_id, once),
            (generation, method, path),
            headers,
            body,
            reservation,
        )
        .await),
    }
}

/// Forward a read, tracked under `caller` from before it is sent until its answer is read,
/// so a newer instance's attach cancels it at any point.
async fn read(
    control: &HostControl,
    proxy: &Proxy,
    caller: Caller,
    method: &str,
    path: &str,
    headers: &[(header::HeaderName, header::HeaderValue)],
    body: Incoming,
) -> Response<ProxyBody> {
    let sending = {
        let (control, method, path, headers) = (
            control.clone(),
            method.to_owned(),
            path.to_owned(),
            headers.to_vec(),
        );
        tokio::spawn(async move {
            control
                .open(&method, &path, &headers, Upload::new(body))
                .await
        })
    };
    let _abort_on_disconnect = AbortSending(sending.abort_handle());
    proxy.track(caller, sending.abort_handle());
    match sending.await {
        Ok(Ok((response, mut connection))) => {
            proxy.track(caller, connection.abort_handle());
            // An event stream stays open for as long as its caller listens, so it must not
            // keep one of the few places other reads wait for.
            let streams = response
                .headers()
                .get(header::CONTENT_TYPE)
                .and_then(|value| value.to_str().ok())
                .is_some_and(|value| value.trim_start().starts_with("text/event-stream"));
            if streams {
                connection.leave_read_bound();
            }
            let (head, body) = response.into_parts();
            answer_head(
                head.status,
                &head.headers,
                ProxyBody::forwarded(body, connection),
                false,
            )
        }
        Ok(Err(error)) => host_failure(error),
        Err(_) => {
            Refusal::stale("a newer instance attached; this read was cancelled".into()).answer()
        }
    }
}

struct AbortSending(tokio::task::AbortHandle);

impl Drop for AbortSending {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// Bound the time a caller can stream its request to the host, not the time it can
/// read the host's response. The latter can legitimately be a long-running event feed.
struct Upload {
    body: Incoming,
    deadline: Pin<Box<tokio::time::Sleep>>,
}

impl Upload {
    fn new(body: Incoming) -> Self {
        Self {
            body,
            deadline: Box::pin(tokio::time::sleep(limits::BODY_WITHIN)),
        }
    }
}

impl Body for Upload {
    type Data = Bytes;
    type Error = BoxError;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, BoxError>>> {
        use std::future::Future;
        if !self.body.is_end_stream() && self.deadline.as_mut().poll(cx).is_ready() {
            return Poll::Ready(Some(Err("request body did not arrive in time".into())));
        }
        Pin::new(&mut self.body)
            .poll_frame(cx)
            .map_err(|error| Box::new(error) as BoxError)
    }

    fn is_end_stream(&self) -> bool {
        self.body.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        self.body.size_hint()
    }
}

fn host_failure(error: CallError) -> Response<ProxyBody> {
    let (code, message) = match error {
        CallError::NotSent(why) => (code::HOST_UNREACHABLE, why),
        CallError::Lost(why) => (code::OUTCOME_UNKNOWN, why),
    };
    json_answer(
        StatusCode::BAD_GATEWAY,
        &serde_json::json!({"error": code, "message": message}),
    )
}

/// The answer an op record gives a caller that reuses its op id.
fn from_record(op: OpRecord) -> Response<ProxyBody> {
    let result = op.result.clone().unwrap_or_default();
    let mut response = match op.state {
        OpState::Done if result.get("error").is_none() => {
            let status = result["status"]
                .as_u64()
                .and_then(|status| u16::try_from(status).ok())
                .and_then(|status| StatusCode::from_u16(status).ok())
                .unwrap_or(StatusCode::OK);
            json_answer(status, &result["body"])
        }
        OpState::Done => json_answer(
            StatusCode::BAD_GATEWAY,
            &serde_json::json!({"error": code::NOT_SENT, "op": op}),
        ),
        _ => json_answer(
            StatusCode::CONFLICT,
            &serde_json::json!({"error": code::OUTCOME_UNKNOWN, "op": op}),
        ),
    };
    response
        .headers_mut()
        .insert(REPLAYED_HEADER, header::HeaderValue::from_static("true"));
    response
}

/// Send a new mutation on a task of its own, which records its outcome whatever becomes
/// of the caller, and pass its answer to the caller as it arrives. The record of a `once`
/// op keeps no answer body: nobody can ask for it again.
async fn mutate(
    holder: Arc<Holder>,
    control: HostControl,
    (op_id, once): (String, bool),
    mutation: (u64, String, String),
    headers: Vec<(header::HeaderName, header::HeaderValue)>,
    body: Incoming,
    reservation: limits::Reservation,
) -> Response<ProxyBody> {
    let (_generation, method, path) = mutation;
    let prompt = method == "POST" && path.starts_with("/api/session/") && path.ends_with("/prompt");
    let (head_sender, head) = tokio::sync::oneshot::channel();
    let (frames, received) = tokio::sync::mpsc::channel(MUTATION_FRAMES);
    let budget = thalamus_harness_opencode::http::Mutation::for_request(&method, &path).budget();
    tokio::spawn(async move {
        let _reservation = reservation;
        holder.set_op(&op_id, OpState::Pending, None);
        #[cfg(all(unix, feature = "test-support", debug_assertions))]
        super::request_recorder::record(_generation, &method, &path);
        let sent = tokio::time::timeout(
            budget,
            control.open(&method, &path, &headers, Upload::new(body)),
        )
        .await
        .unwrap_or_else(|_| Err(CallError::Lost("no answer in time".into())));
        let (response, _connection) = match sent {
            Ok(sent) => sent,
            Err(CallError::NotSent(why)) => {
                holder.set_op(
                    &op_id,
                    OpState::Done,
                    Some(serde_json::json!({"error": code::NOT_SENT, "message": why})),
                );
                let _ = head_sender.send(Err(CallError::NotSent(why)));
                return;
            }
            Err(CallError::Lost(why)) => {
                holder.set_op(
                    &op_id,
                    OpState::Unknown,
                    Some(serde_json::json!({"error": "lost", "message": why})),
                );
                let _ = head_sender.send(Err(CallError::Lost(why)));
                return;
            }
        };
        let (head, mut body) = response.into_parts();
        let status = head.status.as_u16();
        let _ = head_sender.send(Ok((head.status, head.headers)));
        let mut kept = Vec::new();
        let mut too_long = false;
        let drained = tokio::time::timeout(budget, async {
            while let Some(frame) = body.frame().await {
                let frame = frame.map_err(|error| error.to_string())?;
                if let Some(data) = frame.data_ref() {
                    if once {
                        // Nothing to keep: the record goes once the op is done.
                    } else if kept.len() + data.len() <= OP_ANSWER_BYTES {
                        kept.extend_from_slice(data);
                    } else {
                        too_long = true;
                    }
                }
                // A caller that has gone away no longer reads; the op still runs to its end.
                let _ = frames.send(Ok(frame)).await;
            }
            Ok::<(), String>(())
        })
        .await
        .unwrap_or_else(|_| Err("no answer in time".into()));
        match drained {
            Ok(()) => {
                let body = if once {
                    serde_json::Value::Null
                } else if too_long {
                    serde_json::json!({"too_long": true})
                } else {
                    serde_json::from_slice(&kept).unwrap_or_else(|_| {
                        serde_json::Value::String(String::from_utf8_lossy(&kept).into_owned())
                    })
                };
                holder.set_op(
                    &op_id,
                    OpState::Done,
                    Some(serde_json::json!({"status": status, "body": body})),
                );
            }
            Err(why) => {
                holder.set_op(
                    &op_id,
                    OpState::Unknown,
                    Some(serde_json::json!({"error": "lost", "status": status, "message": why})),
                );
                let _ = frames.send(Err(why.into())).await;
            }
        }
    });
    match head.await {
        Ok(Ok((status, headers))) => {
            answer_head(status, &headers, ProxyBody::channel(received), prompt)
        }
        Ok(Err(error)) => host_failure(error),
        Err(_) => host_failure(CallError::Lost("the op's task ended".into())),
    }
}

/// Serve the host-call listener for as long as the holder runs.
pub(super) async fn serve(
    listener: tokio::net::TcpListener,
    holder: Arc<Holder>,
    proxy: Arc<Proxy>,
) {
    let slots = Arc::new(tokio::sync::Semaphore::new(CONNECTIONS));
    loop {
        let Ok((stream, _)) = listener.accept().await else {
            tokio::time::sleep(Duration::from_millis(50)).await;
            continue;
        };
        let Some((stream, slot)) = limits::http_slot(&slots, stream) else {
            continue;
        };
        let (holder, proxy) = (holder.clone(), proxy.clone());
        tokio::spawn(async move {
            let _slot = slot;
            let service = hyper::service::service_fn(move |request| {
                handle(request, holder.clone(), proxy.clone())
            });
            let _ = limits::http()
                .serve_connection(hyper_util::rt::TokioIo::new(stream), service)
                .await;
        });
    }
}

#[cfg(test)]
mod tests;
