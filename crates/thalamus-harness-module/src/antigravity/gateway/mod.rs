//! A session-authenticated, loopback-only Antigravity gateway.

use std::collections::HashMap;
use std::convert::Infallible;
use std::net::{Ipv4Addr, SocketAddr};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use cortexkit_role_llm_runner::run::RunError;
use http_body_util::{combinators::UnsyncBoxBody, BodyExt, Full, Limited};
use hyper::body::Incoming;
use hyper::header::{CONNECTION, CONTENT_TYPE};
use hyper::{Method, Request, Response, StatusCode};
use hyper_util::rt::{TokioIo, TokioTimer};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use tokio::net::TcpListener;
use tokio::sync::watch;
use tokio::task::{JoinHandle, JoinSet};

pub(crate) mod fork;
mod forward;
mod generate;
pub mod history;
mod kept;
mod native;
pub mod native_forward;
mod payer;
pub(super) mod provider_error;
mod request;
mod run_limits;
pub mod services;
mod stream;
pub mod system;
pub mod tools;

#[cfg(test)]
pub(super) mod tests;

pub use forward::{ForkCall, Forward, ForwardCall, SyntheticForward};
pub use history::{HistoryRender, Step as HistoryStep};
pub use request::{IdentityRender, ModelRequest, Render, RequestClass};
pub use services::{
    Account, AccountReport, CatalogCheck, CatalogGate, Compaction, PayerSink, Receipt, ReceiptRead,
    Routing, SpendGate, StepPlan, Vault, VaultReport,
};

use crate::Error;

pub const SESSION_HEADER: &str = "x-thalamus-antigravity-key";

const MAX_CONNECTIONS: usize = 16;
const MAX_REQUEST_BYTES: usize = 16 * 1024 * 1024;
const READ_TIMEOUT: Duration = Duration::from_secs(30);

type BoxError = Error;
type Body = UnsyncBoxBody<Bytes, BoxError>;
type SessionTable = Arc<Mutex<HashMap<String, Arc<Registration>>>>;

/// The run whose model and billing attribution belong to a registered session.
#[derive(Clone, Debug)]
pub struct RunBinding {
    pub run_id: String,
    pub turn_id: String,
    pub model: String,
    /// The already resolved model id served on the loopback model list.
    pub route_id: String,
    pub input_token_limit: u64,
    pub output_token_limit: u64,
    pub spend_admission_id: Option<String>,
}

/// The authenticated context passed across the render and service seams. It contains no secret.
#[derive(Clone, Debug)]
pub struct Session {
    pub session_ref: String,
    pub run: RunBinding,
}

pub struct GatewayDeps {
    pub forward: Arc<dyn Forward>,
    pub render: Arc<dyn Render>,
    pub routing: Arc<dyn Routing>,
    pub vault: Arc<dyn Vault>,
    pub spend: Arc<dyn SpendGate>,
    pub payer: Arc<dyn PayerSink>,
    pub catalog: Arc<dyn CatalogCheck>,
}

pub struct GatewayHandle {
    address: SocketAddr,
    sessions: SessionTable,
    listener: JoinHandle<()>,
    forks: Arc<fork::ForkLane>,
}

struct Registration {
    session: Session,
    secret_digest: [u8; 32],
    /// False once the session is registered again or forgotten.
    live: watch::Sender<bool>,
    account: Arc<tokio::sync::Mutex<generate::RunAccount>>,
    terminal: watch::Sender<Option<RunError>>,
}

impl GatewayHandle {
    /// What the gateway keeps for forks, and how it sends a fork's request.
    pub(crate) fn forks(&self) -> &Arc<fork::ForkLane> {
        &self.forks
    }

    pub fn url(&self) -> String {
        format!("http://{}", self.address)
    }

    pub fn register_session(
        &self,
        session_ref: impl Into<String>,
        secret: String,
        run: RunBinding,
    ) -> watch::Receiver<Option<RunError>> {
        let session_ref = session_ref.into();
        let mut sessions = self.sessions.lock().unwrap_or_else(|p| p.into_inner());
        let previous = sessions.remove(&session_ref);
        let (account, terminal) = if let Some(previous) = previous.filter(|previous| {
            previous.live.send_replace(false);
            previous.session.run.run_id == run.run_id
        }) {
            (previous.account.clone(), previous.terminal.clone())
        } else {
            (Arc::default(), watch::Sender::new(None))
        };
        let refusal = terminal.subscribe();
        if secret.is_empty() || !valid_model_id(&run.route_id) {
            tracing::warn!(target: "antigravity", "refused an invalid gateway registration");
            return refusal;
        }
        sessions.insert(
            session_ref.clone(),
            Arc::new(Registration {
                session: Session { session_ref, run },
                secret_digest: Sha256::digest(secret.as_bytes()).into(),
                live: watch::Sender::new(true),
                account,
                terminal,
            }),
        );
        refusal
    }

    pub fn forget_session(&self, session_ref: &str) {
        let mut sessions = self.sessions.lock().unwrap_or_else(|p| p.into_inner());
        if let Some(previous) = sessions.remove(session_ref) {
            previous.live.send_replace(false);
        }
    }
}

impl Drop for GatewayHandle {
    fn drop(&mut self) {
        self.listener.abort();
    }
}

/// Listen on an ephemeral loopback port. No traffic is sent until a live session requests it.
pub async fn start(deps: GatewayDeps) -> Result<GatewayHandle, Error> {
    let tcp = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let address = tcp.local_addr()?;
    let sessions = SessionTable::default();
    let state = Arc::new(State {
        deps,
        sessions: sessions.clone(),
        kept: kept::Kept::default(),
    });
    let forks = Arc::new(fork::ForkLane::new(state.clone()));
    let listener = tokio::spawn(accept(tcp, state));
    Ok(GatewayHandle {
        address,
        sessions,
        listener,
        forks,
    })
}

struct State {
    deps: GatewayDeps,
    sessions: SessionTable,
    kept: kept::Kept,
}

async fn accept(tcp: TcpListener, state: Arc<State>) {
    let mut connections = JoinSet::new();
    loop {
        tokio::select! {
            _ = connections.join_next(), if !connections.is_empty() => {},
            accepted = tcp.accept(), if connections.len() < MAX_CONNECTIONS => {
                let (stream, peer) = match accepted {
                    Ok(accepted) => accepted,
                    Err(error) => {
                        tracing::warn!(target: "antigravity", %error, "the gateway could not accept a connection");
                        tokio::time::sleep(Duration::from_millis(100)).await;
                        continue;
                    }
                };
                if !peer.ip().is_loopback() {
                    continue;
                }
                let state = state.clone();
                connections.spawn(async move {
                    let service = hyper::service::service_fn(move |request| {
                        let state = state.clone();
                        async move { Ok::<_, Infallible>(handle(&state, request).await) }
                    });
                    let _ = hyper::server::conn::http1::Builder::new()
                        .timer(TokioTimer::new())
                        .header_read_timeout(READ_TIMEOUT)
                        .serve_connection(TokioIo::new(stream), service)
                        .await;
                });
            }
        }
    }
}

async fn handle(state: &State, request: Request<Incoming>) -> Response<Body> {
    // The path names only the gateway route and the model, never a secret.
    let path = request.uri().path().to_owned();
    let result = match authenticate(&state.sessions, &request) {
        Ok(registration) => serve(state, &registration, request).await,
        Err(refusal) => Err(refusal),
    };
    result.unwrap_or_else(|refusal| {
        tracing::info!(target: "antigravity", status = refusal.status.as_u16(), code = refusal.code,
            %path, reason = %refusal.message, "the gateway refused a request");
        let mut response = json_response(
            refusal.status,
            json!({"error": {
                "code": refusal.status.as_u16(), "status": refusal.code, "message": refusal.message
            }}),
        );
        response
            .headers_mut()
            .insert(CONNECTION, "close".parse().expect("valid header value"));
        response
    })
}

fn authenticate(
    sessions: &SessionTable,
    request: &Request<Incoming>,
) -> Result<Arc<Registration>, Refusal> {
    let invalid = || {
        Refusal::new(
            StatusCode::UNAUTHORIZED,
            "UNAUTHENTICATED",
            "no live session matches the launch key",
        )
    };
    let mut keys = request.headers().get_all(SESSION_HEADER).iter();
    let key = keys
        .next()
        .filter(|key| !key.is_empty())
        .ok_or_else(invalid)?;
    if keys.next().is_some() {
        return Err(invalid());
    }
    let hash: [u8; 32] = Sha256::digest(key.as_bytes()).into();
    let sessions = sessions.lock().unwrap_or_else(|p| p.into_inner());
    let mut matches = sessions.values().filter(|registration| {
        hash.iter()
            .zip(registration.secret_digest)
            .fold(0, |diff, (a, b)| diff | (a ^ b))
            == 0
    });
    let session = matches.next().ok_or_else(invalid)?;
    if matches.next().is_some() {
        return Err(invalid());
    }
    Ok(session.clone())
}

async fn serve(
    state: &State,
    registration: &Registration,
    request: Request<Incoming>,
) -> Result<Response<Body>, Refusal> {
    let run = &registration.session.run;
    let user_agent = request.headers().get(hyper::header::USER_AGENT).cloned();
    match (
        request.method(),
        request.uri().path(),
        request.uri().query(),
    ) {
        (&Method::GET, "/v1beta/models", Some("pageSize=1000")) => {
            return Ok(json_response(
                StatusCode::OK,
                json!({"models": [{
                    "name": format!("models/{}", run.route_id),
                    "displayName": run.route_id,
                    "version": "001",
                    "inputTokenLimit": run.input_token_limit,
                    "outputTokenLimit": run.output_token_limit,
                    "supportedGenerationMethods": ["generateContent"],
                }]}),
            ));
        }
        (&Method::POST, path, Some("alt=sse")) if route_model(path).is_some() => {
            let addressed = route_model(path);
            if addressed != Some(run.route_id.as_str())
                && addressed != Some(super::route::agent_model(&run.route_id))
            {
                return Err(Refusal::new(
                    StatusCode::NOT_FOUND,
                    "NOT_FOUND",
                    "the model is not bound to this run",
                ));
            }
        }
        _ => {
            return Err(Refusal::new(
                StatusCode::NOT_FOUND,
                "NOT_FOUND",
                "unsupported gateway route",
            ))
        }
    }
    let bytes = tokio::time::timeout(
        READ_TIMEOUT,
        Limited::new(request.into_body(), MAX_REQUEST_BYTES).collect(),
    )
    .await
    .map_err(|_| {
        Refusal::new(
            StatusCode::REQUEST_TIMEOUT,
            "DEADLINE_EXCEEDED",
            "request body timed out",
        )
    })?
    .map_err(|error| {
        if error.is::<http_body_util::LengthLimitError>() {
            Refusal::new(
                StatusCode::PAYLOAD_TOO_LARGE,
                "RESOURCE_EXHAUSTED",
                "request body is too large",
            )
        } else {
            Refusal::invalid("could not read request body")
        }
    })?
    .to_bytes();
    let body: Value =
        serde_json::from_slice(&bytes).map_err(|_| Refusal::invalid("request body is not JSON"))?;
    if !body.is_object() {
        return Err(Refusal::invalid("request body must be an object"));
    }
    generate::serve(
        state,
        registration,
        ModelRequest {
            model: run.route_id.clone(),
            body,
            reported_prompt_cap: None,
        },
        user_agent.as_ref(),
    )
    .await
}

fn route_model(path: &str) -> Option<&str> {
    path.strip_prefix("/v1beta/models/")?
        .strip_suffix(":streamGenerateContent")
        .filter(|id| valid_model_id(id))
}

fn valid_model_id(id: &str) -> bool {
    !id.is_empty()
        && id
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"-_.".contains(&byte))
}

fn json_response(status: StatusCode, value: Value) -> Response<Body> {
    Response::builder()
        .status(status)
        .header(CONTENT_TYPE, "application/json")
        .body(
            Full::new(Bytes::from(value.to_string()))
                .map_err(|never| match never {})
                .boxed_unsync(),
        )
        .expect("valid JSON response")
}

/// A failure that can be sent to the agent without disclosing upstream or vault data.
#[derive(Clone, Debug)]
pub struct Refusal {
    pub status: StatusCode,
    pub code: &'static str,
    pub message: String,
    /// The error the run ends with when this refusal ends it ([`Refusal::ending_run`]):
    /// the gateway then ends the agent's turn at once rather than leaving it to the agent.
    pub run_error: Option<Box<RunError>>,
}

impl Refusal {
    pub fn new(status: StatusCode, code: &'static str, message: impl Into<String>) -> Self {
        Self {
            status,
            code,
            message: message.into(),
            run_error: None,
        }
    }

    /// This refusal, ending the run with `error`.
    pub fn ending_run(mut self, error: RunError) -> Self {
        self.run_error = Some(Box::new(error));
        self
    }

    fn invalid(message: &str) -> Self {
        Self::new(StatusCode::BAD_REQUEST, "INVALID_ARGUMENT", message)
    }
}
