//! The loopback endpoint the OpenCode 2 server's plugin calls. The module hands the
//! plugin its address and a 256-bit token at server launch (the token through an
//! inherited pipe, never the environment). The token admits only sessions the module
//! hosts on that server; every other session is refused before any work.
//!
//! Routes, each a POST of JSON naming `session_id` (OpenCode's session id):
//! - `/oc2/surface`: the system text and tools the session's next model request uses,
//!   with `install: true` when a due plan change is offered (see `confirm`).
//! - `/oc2/surface/confirm`: the plugin applied an offered change (`verified`), or not.
//! - `/oc2/tools/execute`, `/oc2/tools/cancel`: one plan tool call, run in the module.
//! - `/oc2/pre_user`: typed text through the session's pre-user hooks.
//! - `/oc2/routing`: the account routing chose for the session's active run.
use super::Opencode2Host;
use crate::bridge::shim_v4::{self, Transport};
use crate::runner::Runner;
use bytes::Bytes;
use http_body_util::{BodyExt, Full, Limited};
use hyper::{body::Incoming, Request, Response, StatusCode};
use serde_json::{json, Value};
use std::sync::Arc;

pub const SURFACE: &str = "/oc2/surface";
pub const SURFACE_CONFIRM: &str = "/oc2/surface/confirm";
pub const TOOLS_EXECUTE: &str = "/oc2/tools/execute";
pub const TOOLS_CANCEL: &str = "/oc2/tools/cancel";
pub const PRE_USER: &str = "/oc2/pre_user";
pub const ROUTING: &str = "/oc2/routing";

pub struct Endpoint {
    runner: Arc<Runner>,
    host: Arc<Opencode2Host>,
    transport: Arc<Transport>,
    tools: crate::head_tools::HeadTools,
    token: String,
}

/// 32 bytes from the operating system's generator, as 64 lowercase hex characters.
fn secret() -> String {
    use rand::RngCore;
    let mut bytes = [0u8; 32];
    rand::rngs::OsRng.fill_bytes(&mut bytes);
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

/// A fixed-length comparison whose running difference the compiler can't short-circuit.
fn secret_eq(expected: &str, supplied: &str) -> bool {
    if expected.len() != supplied.len() {
        return false;
    }
    let mut difference = 0u8;
    for (a, b) in expected.bytes().zip(supplied.bytes()) {
        difference = std::hint::black_box(difference | (a ^ b));
    }
    difference == 0
}

impl Endpoint {
    pub fn new(runner: Arc<Runner>, host: Arc<Opencode2Host>) -> Arc<Self> {
        let transport = Arc::new(Transport::default());
        transport.set_ingest(runner.clone());
        let tools =
            crate::head_tools::HeadTools::new(runner.clone(), transport.clone(), host.ledger());
        Arc::new(Self {
            runner,
            host,
            transport,
            tools,
            token: secret(),
        })
    }

    pub fn token(&self) -> &str {
        &self.token
    }

    pub async fn exchange(&self, token: &str, path: &str, value: Value) -> (StatusCode, Value) {
        if !matches!(
            path,
            SURFACE | SURFACE_CONFIRM | TOOLS_EXECUTE | TOOLS_CANCEL | PRE_USER | ROUTING
        ) {
            return (StatusCode::NOT_FOUND, json!({"error": "unknown_route"}));
        }
        if !secret_eq(&self.token, token) {
            return (StatusCode::UNAUTHORIZED, json!({"error": "not_admitted"}));
        }
        let session = value["session_id"].as_str().unwrap_or_default().to_owned();
        let Some((key, reference)) = self.host.hosted(&session) else {
            // Not a session the module hosts: the plugin leaves it alone.
            return (StatusCode::OK, json!({"managed": false}));
        };
        let result = self.request(&key, &reference, &session, path, value).await;
        if let Err(reason) = &result {
            tracing::warn!(target: "opencode2", %session, %path, %reason, "OpenCode 2 plugin request refused");
        }
        (
            StatusCode::OK,
            result.unwrap_or_else(|reason| json!({"accepted": false, "reason": reason})),
        )
    }

    async fn request(
        &self,
        key: &str,
        reference: &str,
        session: &str,
        path: &str,
        value: Value,
    ) -> Result<Value, &'static str> {
        match path {
            SURFACE => {
                let mut surface = self
                    .runner
                    .run_start_surface(reference)
                    .await
                    .map_err(|_| "shim_unavailable")?;
                surface["managed"] = json!(true);
                // Before a model request (`step: true`), the session's compaction runs
                // first: the request renders from the plan it answers, or is refused.
                if value["step"] == true {
                    let digest = crate::runner::store::transcript::digest(
                        &json!({"system": surface["system_text"], "tools": surface["tools"]}),
                    );
                    match self.runner.compaction_step(reference, &digest).await {
                        Ok(Some(step)) => {
                            surface["plan"] =
                                serde_json::to_value(&step.plan).map_err(|_| "shim_unavailable")?;
                            surface["view_version"] = json!(step.view_version);
                        }
                        Ok(None) => {}
                        Err(refusal) => {
                            tracing::warn!(target: "opencode2", %session, code = %refusal.code,
                                message = %refusal.message, "a model step was refused");
                            return Ok(json!({"managed": true, "refused": refusal.code}));
                        }
                    }
                }
                Ok(surface)
            }
            SURFACE_CONFIRM => {
                let generation = value["generation"].as_u64().ok_or("invalid_request")?;
                let verified = value["verified"].as_bool().ok_or("invalid_request")?;
                let reason = value["reason"]
                    .as_str()
                    .filter(|reason| reason.len() <= 256 && !reason.chars().any(char::is_control))
                    .unwrap_or("install_not_verified");
                let answer = self
                    .runner
                    .confirm_surface(reference, generation, verified, reason)
                    .await
                    .map_err(|_| "shim_unavailable")?;
                if verified {
                    self.tools.forget(session);
                }
                Ok(answer)
            }
            TOOLS_EXECUTE | TOOLS_CANCEL => {
                let host: Arc<dyn crate::runner::host::Host> = self.host.clone();
                self.tools
                    .call(
                        crate::native_tools::NoticeTarget::Host(host, key.to_owned()),
                        reference,
                        session,
                        path == TOOLS_CANCEL,
                        &value,
                    )
                    .await
            }
            PRE_USER => {
                self.transport
                    .request(reference, shim_v4::PRE_USER, value)
                    .await
            }
            ROUTING => {
                let choice = self.runner.route_account(reference, &value).await;
                Ok(json!({"choice": choice}))
            }
            _ => Err("unknown_route"),
        }
    }

    async fn http(
        self: Arc<Self>,
        request: Request<Incoming>,
    ) -> Result<Response<Full<Bytes>>, std::convert::Infallible> {
        let path = request.uri().path().to_owned();
        let token = request
            .headers()
            .get("authorization")
            .and_then(|h| h.to_str().ok())
            .and_then(|s| s.strip_prefix("Bearer "))
            .unwrap_or_default()
            .to_owned();
        let post = request.method() == hyper::Method::POST;
        // The upload is read whatever the answer, so a refusal never resets the
        // connection with unread data.
        let body = tokio::time::timeout(
            std::time::Duration::from_secs(10),
            Limited::new(request.into_body(), 4 * 1024 * 1024).collect(),
        )
        .await;
        let result = if !post {
            (
                StatusCode::METHOD_NOT_ALLOWED,
                json!({"error": "method_not_allowed"}),
            )
        } else {
            match body {
                Ok(Ok(body)) => match serde_json::from_slice(&body.to_bytes()) {
                    Ok(value) => self.exchange(&token, &path, value).await,
                    Err(_) => (StatusCode::BAD_REQUEST, json!({"error": "invalid_request"})),
                },
                _ => (StatusCode::BAD_REQUEST, json!({"error": "invalid_request"})),
            }
        };
        Ok(Response::builder()
            .status(result.0)
            .header("content-type", "application/json")
            .body(Full::new(Bytes::from(result.1.to_string())))
            .unwrap())
    }
}

/// The endpoint's listener; dropping it stops serving.
pub struct Listener {
    task: tokio::task::JoinHandle<()>,
    pub url: String,
}
impl Drop for Listener {
    fn drop(&mut self) {
        self.task.abort();
    }
}

pub async fn listen(endpoint: Arc<Endpoint>) -> Result<Listener, crate::Error> {
    let socket = tokio::net::TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0)).await?;
    let url = format!("http://{}", socket.local_addr()?);
    let task = tokio::spawn(async move {
        let mut connections = tokio::task::JoinSet::new();
        loop {
            tokio::select! {
                result = socket.accept() => {
                    let Ok((stream, _)) = result else { break; };
                    let endpoint = endpoint.clone();
                    connections.spawn(async move {
                        let service = hyper::service::service_fn(move |request| endpoint.clone().http(request));
                        let _ = hyper::server::conn::http1::Builder::new()
                            .serve_connection(hyper_util::rt::TokioIo::new(stream), service).await;
                    });
                }
                _ = connections.join_next(), if !connections.is_empty() => {}
            }
        }
    });
    Ok(Listener { task, url })
}
