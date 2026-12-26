//! Forwarding to Google's Cloud Code endpoint in the form the Antigravity agent's own client
//! uses, with the access token of the login routing chose. The token is read here, per
//! request, and goes nowhere else: the rest of the gateway sees only the account and its
//! project.
//!
//! What the agent's client sends, from AGAUTH's 1.5.23 capture
//! (`research/antigravity-native-captures/`): HTTP/1.1 over TLS, offering only
//! `http/1.1`; the headers `Host`, `User-Agent`, `Content-Length`, `Authorization`,
//! `Content-Type`, `Accept-Encoding: gzip`, in that order and case; the daily host first.
//! The `User-Agent` is the agent's own, taken from its request to the gateway, so it
//! carries the agent's real version and build number.

use std::collections::HashMap;
use std::io::Write;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use bytes::Bytes;
use flate2::write::GzDecoder;
use http_body_util::{BodyExt, Full, StreamBody};
use hyper::body::{Frame, Incoming};
use hyper::header::{
    HeaderValue, ACCEPT_ENCODING, AUTHORIZATION, CONTENT_ENCODING, CONTENT_LENGTH, CONTENT_TYPE,
    HOST, USER_AGENT,
};
use hyper::{Method, Request, Response, StatusCode, Uri};
use hyper_util::client::legacy::connect::{Connect, HttpConnector};
use hyper_util::client::legacy::Client;
use hyper_util::rt::TokioExecutor;
use serde_json::{json, Value};
use zeroize::Zeroizing;

use super::native::{self, Conversation, Step};
use super::upload::{self, Patience, Progress};
use super::{Account, Body, BoxError, ForkCall, Forward, ForwardCall, Refusal};
use crate::upload::Awake;

mod fork;

/// The Cloud Code hosts the agent's client tries, in order.
const HOSTS: [&str; 2] = [
    "https://daily-cloudcode-pa.googleapis.com",
    "https://cloudcode-pa.googleapis.com",
];
const GENERATE_PATH: &str = "/v1internal:streamGenerateContent?alt=sse";
const MODELS_PATH: &str = "/v1internal:fetchAvailableModels";
/// How long one login's model list is used before it is read again. A route the list
/// doesn't name is read again at once.
const MODELS_TTL: Duration = Duration::from_secs(60 * 60);
const MAX_MODELS_BYTES: usize = 1024 * 1024;
/// How long a short answer, such as the model list or a refusal, may take to arrive in full.
const BODY_TIMEOUT: Duration = Duration::from_secs(30);
/// Sessions and logins remembered at once; the least recently used is forgotten first.
const MAX_REMEMBERED: usize = 1024;

/// An access token for one request. It is neither cloned nor printed, and its bytes are
/// cleared when it is dropped.
pub struct AccessToken(Zeroizing<String>);

impl AccessToken {
    pub fn new(token: String) -> Self {
        Self(Zeroizing::new(token))
    }

    fn header(&self) -> Result<HeaderValue, Refusal> {
        let text = Zeroizing::new(format!("Bearer {}", self.0.as_str()));
        let mut value = HeaderValue::from_str(&text)
            .map_err(|_| Refusal::invalid("the account's access token is not a header value"))?;
        value.set_sensitive(true);
        Ok(value)
    }
}

/// Reads the access token of the login routing chose, bound to the project receipt's version.
#[async_trait]
pub trait TokenVault: Send + Sync {
    /// With `fresh`, read the vault again after the upstream refused the last token.
    /// Return `credential_rotated` if the token no longer matches the receipt version.
    async fn token(
        &self,
        account: &Account,
        record_version: u64,
        fresh: bool,
    ) -> Result<AccessToken, Refusal>;
}

/// Per credential: when its model list was read, and its route ids' model enums.
type ModelLists = HashMap<String, (Instant, HashMap<String, String>)>;

pub struct NativeForward<C = crate::upstream_tls::Connector> {
    tokens: std::sync::Arc<dyn TokenVault>,
    hosts: Vec<Uri>,
    client: Awake<C>,
    patience: Patience,
    models: Mutex<ModelLists>,
    /// Per session: the step its last request took.
    steps: Mutex<HashMap<String, Step>>,
}

impl NativeForward {
    /// Fails when the TLS settings can't be made.
    pub fn new(tokens: std::sync::Arc<dyn TokenVault>) -> std::io::Result<Self> {
        let connector = crate::upstream_tls::connector()?;
        let hosts = HOSTS
            .iter()
            .map(|host| host.parse().expect("a valid host URI"))
            .collect();
        Ok(Self::with(tokens, hosts, connector))
    }
}

impl NativeForward<HttpConnector> {
    /// Forwarding to a local stand-in for Cloud Code over plain HTTP, for the real-agent
    /// test rig. Only a loopback listener is accepted.
    #[cfg(any(test, feature = "test-support"))]
    pub(crate) fn loopback(
        tokens: std::sync::Arc<dyn TokenVault>,
        upstream: std::net::SocketAddr,
    ) -> std::io::Result<Self> {
        if !upstream.ip().is_loopback() || upstream.port() == 0 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "the stand-in upstream must have a loopback address and port",
            ));
        }
        let host = format!("http://{upstream}")
            .parse()
            .map_err(std::io::Error::other)?;
        Ok(Self::with(tokens, vec![host], HttpConnector::new()))
    }
}

impl<C: Connect + Clone + Send + Sync + 'static> NativeForward<C> {
    fn with(tokens: std::sync::Arc<dyn TokenVault>, hosts: Vec<Uri>, connector: C) -> Self {
        let client = Awake::new(move || {
            Client::builder(TokioExecutor::new())
                .retry_canceled_requests(false)
                .http1_title_case_headers(true)
                .build(connector.clone())
        });
        Self {
            tokens,
            hosts,
            client,
            patience: upload::PATIENCE,
            models: Mutex::default(),
            steps: Mutex::default(),
        }
    }

    /// The step this request takes. A retry keeps the last request's step. A session's
    /// first request after a module restart starts from the number of model turns its
    /// history holds, so the count continues instead of starting over.
    fn step(&self, call: &ForwardCall<'_>) -> Step {
        let mut steps = self.steps.lock().unwrap_or_else(|p| p.into_inner());
        let last = steps.get(call.session_ref).copied();
        let step = match last {
            Some(last) if call.retry => last,
            Some(last) => Step::next(Some(last), crate::now().0),
            None => {
                let turns = call.body["contents"].as_array().map_or(0, |contents| {
                    contents
                        .iter()
                        .filter(|content| content["role"] == "model")
                        .count()
                });
                Step {
                    at_ms: crate::now().0,
                    index: turns as u64,
                }
            }
        };
        remember(&mut steps, call.session_ref, step, |step| step.at_ms);
        step
    }

    /// One request, to the first host a connection can be made to. Nothing goes to a second
    /// host once some of it was sent: Google may be working on it, and may bill it. `catalog`
    /// is asked before each host when the request is one to the model; a read of the login's
    /// model list has none. `progress` tells how far the request came.
    async fn post(
        &self,
        path: &str,
        user_agent: &HeaderValue,
        token: &HeaderValue,
        body: &Bytes,
        catalog: Option<&super::CatalogGate<'_>>,
        progress: &Arc<Progress>,
    ) -> Result<Response<Incoming>, Refusal> {
        let mut unreached = upload::unreachable_host();
        for host in &self.hosts {
            let authority = host.authority().expect("hosts have an authority").as_str();
            let request = Request::builder()
                .method(Method::POST)
                .uri(format!(
                    "{}{}",
                    host.to_string().trim_end_matches('/'),
                    path
                ))
                .header(HOST, authority)
                .header(USER_AGENT, user_agent.clone())
                .header(CONTENT_LENGTH, body.len())
                .header(AUTHORIZATION, token.clone())
                .header(CONTENT_TYPE, "application/json")
                .header(ACCEPT_ENCODING, "gzip")
                .body(())
                .expect("a valid upstream request");
            if let Some(catalog) = catalog {
                catalog.clear().await?;
            }
            match upload::send(
                &self.client.client(),
                request,
                body.clone(),
                &self.patience,
                progress,
            )
            .await
            {
                Err(refusal) if upload::is_about_this_host(&refusal) => unreached = refusal,
                answer => return answer,
            }
        }
        Err(unreached)
    }

    /// The model enum Google names `route_id` by for this login, read from the login's
    /// model list. On a refused read, the refusal itself, for the caller to classify as it
    /// would a refused generation. Without an answer the model request wasn't sent, however far
    /// the read came.
    async fn model_enum(
        &self,
        call: &ForwardCall<'_>,
        user_agent: &HeaderValue,
        token: &HeaderValue,
    ) -> Result<Result<String, Box<Response<Body>>>, Refusal> {
        let key = &call.account.credential_id;
        {
            let models = self.models.lock().unwrap_or_else(|p| p.into_inner());
            if let Some(found) = models
                .get(key)
                .filter(|(read, _)| read.elapsed() < MODELS_TTL)
                .and_then(|(_, map)| map.get(call.route_id))
            {
                return Ok(Ok(found.clone()));
            }
        }
        let with_project = json!({"project": call.project}).to_string();
        let mut response = self
            .post(
                MODELS_PATH,
                user_agent,
                token,
                &Bytes::from(with_project),
                None,
                &Arc::default(),
            )
            .await
            .map_err(upload::before_the_request)?;
        // The agent's client asks once more without the project when Google refuses the
        // read with one.
        if response.status() == StatusCode::FORBIDDEN && !call.project.is_empty() {
            response = self
                .post(
                    MODELS_PATH,
                    user_agent,
                    token,
                    &Bytes::from_static(b"{}"),
                    None,
                    &Arc::default(),
                )
                .await
                .map_err(upload::before_the_request)?;
        }
        if !response.status().is_success() {
            return Ok(Err(Box::new(decoded(response))));
        }
        let body = collect(decoded(response), MAX_MODELS_BYTES)
            .await
            .ok_or_else(upload::unreachable_host)?;
        let list: Value = serde_json::from_slice(&body).map_err(|_| upload::unreachable_host())?;
        let map: HashMap<String, String> = list["models"]
            .as_object()
            .into_iter()
            .flatten()
            .filter_map(|(route, entry)| Some((route.clone(), entry["model"].as_str()?.to_owned())))
            .collect();
        let found = map.get(call.route_id).cloned();
        {
            let mut models = self.models.lock().unwrap_or_else(|p| p.into_inner());
            remember(&mut models, key, (Instant::now(), map), |(read, _)| *read);
        }
        Ok(found.ok_or_else(|| {
            Box::new(refusal_response(Refusal::new(
                StatusCode::NOT_FOUND,
                "NOT_FOUND",
                "the account's model list doesn't offer this model",
            )))
        }))
    }
}

#[async_trait]
impl<C: Connect + Clone + Send + Sync + 'static> Forward for NativeForward<C> {
    async fn send(&self, call: ForwardCall<'_>) -> Result<Response<Body>, Refusal> {
        let user_agent = call
            .user_agent
            .cloned()
            .ok_or_else(|| Refusal::invalid("the agent's request carried no user agent"))?;
        let token = self
            .tokens
            .token(call.account, call.record_version, call.fresh)
            .await?
            .header()?;
        // Taken before anything can fail, so a request that is sent again keeps its step.
        let step = self.step(&call);
        let model_enum = match self.model_enum(&call, &user_agent, &token).await? {
            Ok(model_enum) => model_enum,
            Err(refused) => return Ok(*refused),
        };
        let body = native::envelope(
            call.project,
            call.route_id,
            &model_enum,
            call.body,
            &Conversation::for_session(call.session_ref),
            step,
        )?;
        let response = self
            .post(
                GENERATE_PATH,
                &user_agent,
                &token,
                &Bytes::from(body),
                Some(&call.catalog),
                &Arc::default(),
            )
            .await?;
        Ok(decoded(response))
    }

    async fn send_fork(&self, call: ForkCall<'_>) -> Result<Response<Body>, Refusal> {
        self.fork(call).await
    }
}

/// Remembers `value` under `key`, forgetting the oldest entry (by `age`) past the bound.
fn remember<V, A: Ord>(map: &mut HashMap<String, V>, key: &str, value: V, age: impl Fn(&V) -> A) {
    map.insert(key.to_owned(), value);
    if map.len() > MAX_REMEMBERED {
        if let Some(oldest) = map
            .iter()
            .min_by_key(|(_, v)| age(v))
            .map(|(k, _)| k.clone())
        {
            map.remove(&oldest);
        }
    }
}

/// A refusal as an upstream answer in Google's error form, for the caller to classify.
fn refusal_response(refusal: Refusal) -> Response<Body> {
    let body = json!({"error": {
        "code": refusal.status.as_u16(), "status": refusal.code, "message": refusal.message,
    }});
    Response::builder()
        .status(refusal.status)
        .header(CONTENT_TYPE, "application/json")
        .body(
            Full::new(Bytes::from(body.to_string()))
                .map_err(|never| match never {})
                .boxed_unsync(),
        )
        .expect("a valid refusal response")
}

/// The response with its body decoded when Google gzip-encoded it, as asked.
fn decoded(response: Response<Incoming>) -> Response<Body> {
    let gzip = response
        .headers()
        .get(CONTENT_ENCODING)
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| value.trim().eq_ignore_ascii_case("gzip"));
    let (mut parts, body) = response.into_parts();
    if !gzip {
        return Response::from_parts(parts, body.map_err(BoxError::from).boxed_unsync());
    }
    parts.headers.remove(CONTENT_ENCODING);
    parts.headers.remove(CONTENT_LENGTH);
    Response::from_parts(parts, gunzip(body))
}

/// Decodes a gzip body as it arrives, passing on each piece once it decodes, so a stream's
/// events reach the agent without waiting for the end.
fn gunzip(body: Incoming) -> Body {
    let frames = futures_util::stream::unfold(
        Some((body, GzDecoder::new(Vec::new()))),
        |state| async move {
            let (mut body, mut decoder) = state?;
            loop {
                match body.frame().await {
                    Some(Ok(frame)) => {
                        let Ok(data) = frame.into_data() else {
                            continue;
                        };
                        if let Err(error) = decoder.write_all(&data).and_then(|()| decoder.flush())
                        {
                            return Some((Err(BoxError::from(error)), None));
                        }
                        let out = std::mem::take(decoder.get_mut());
                        if !out.is_empty() {
                            return Some((
                                Ok(Frame::data(Bytes::from(out))),
                                Some((body, decoder)),
                            ));
                        }
                    }
                    Some(Err(error)) => return Some((Err(BoxError::from(error)), None)),
                    None => {
                        return match decoder.finish() {
                            Ok(out) if out.is_empty() => None,
                            Ok(out) => Some((Ok(Frame::data(Bytes::from(out))), None)),
                            Err(error) => Some((Err(BoxError::from(error)), None)),
                        };
                    }
                }
            }
        },
    );
    StreamBody::new(frames).boxed_unsync()
}

/// The whole body, when it arrives in time and within `limit` bytes.
pub(super) async fn collect(response: Response<Body>, limit: usize) -> Option<Bytes> {
    let mut body = response.into_body();
    let mut collected = Vec::new();
    let read = async {
        while let Some(frame) = body.frame().await {
            let Ok(data) = frame.ok()?.into_data() else {
                continue;
            };
            if collected.len() + data.len() > limit {
                return None;
            }
            collected.extend_from_slice(&data);
        }
        Some(())
    };
    tokio::time::timeout(BODY_TIMEOUT, read).await.ok()??;
    Some(Bytes::from(collected))
}

#[cfg(test)]
#[path = "native_forward_tests.rs"]
mod tests;
