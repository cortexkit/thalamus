use std::io;
use std::net::SocketAddr;
use std::sync::Arc;

use bytes::Bytes;
use http_body_util::BodyExt;
use hyper::header::{HeaderValue, CONTENT_TYPE};
use hyper::{Method, Request, Response};
use hyper_util::client::legacy::{connect::HttpConnector, Client};
use hyper_util::rt::TokioExecutor;
use serde_json::{json, Value};

use super::upload::{self, Progress, Upload};
use super::{Account, Body, Refusal};
use crate::Error;

#[async_trait::async_trait]
pub trait Forward: Send + Sync {
    /// Send the rendered request for this account and project, returning the upstream's
    /// streaming response with its body decoded. Any provider token stays inside the
    /// implementation.
    async fn send(&self, call: ForwardCall<'_>) -> Result<Response<Body>, Refusal>;

    /// Send a fork's request, as [`Self::send`] does a chat's.
    async fn send_fork(&self, _call: ForkCall<'_>) -> Result<Response<Body>, Refusal> {
        Err(upload::unreachable_host())
    }
}

pub struct ForwardCall<'a> {
    pub session_ref: &'a str,
    pub project: &'a str,
    pub route_id: &'a str,
    pub body: &'a Value,
    pub account: &'a Account,
    pub record_version: u64,
    /// The `User-Agent` the agent sent on its request to the gateway.
    pub user_agent: Option<&'a HeaderValue>,
    /// This send repeats the last one of the same request (after a wait or a refusal).
    pub retry: bool,
    /// Google refused the account's last token: read one the vault has renewed.
    pub fresh: bool,
    /// Asked before every request to the model, once per host that is tried.
    pub catalog: super::CatalogGate<'a>,
}

/// A fork's request: sent on the chat's conversation, but no step of the chat.
pub struct ForkCall<'a> {
    /// As for the chat's requests, except that `body` is unused.
    pub call: ForwardCall<'a>,
    pub(crate) body: &'a super::fork::ForkBody,
    /// What the fork's own trajectory in the chat's conversation is named by.
    pub trajectory: &'a str,
    /// When the request was built; a repeated send keeps it.
    pub at_ms: u64,
    /// How far the request to the model comes.
    pub(crate) progress: &'a Arc<Progress>,
}

/// Send to a synthetic upstream at a loopback socket address without following redirects.
pub struct SyntheticForward {
    upstream: SocketAddr,
    client: Client<HttpConnector, Upload>,
}

impl SyntheticForward {
    pub fn new(upstream: SocketAddr) -> Result<Self, Error> {
        if !upstream.ip().is_loopback() || upstream.port() == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "the synthetic upstream must have a loopback address and port",
            )
            .into());
        }
        Ok(Self {
            upstream,
            client: Client::builder(TokioExecutor::new())
                .retry_canceled_requests(false)
                .build_http(),
        })
    }
}

#[async_trait::async_trait]
impl Forward for SyntheticForward {
    async fn send(&self, call: ForwardCall<'_>) -> Result<Response<Body>, Refusal> {
        let payload = json!({"project": call.project, "model": call.route_id, "input": call.body});
        let upstream = Request::builder()
            .method(Method::POST)
            .uri(format!("http://{}/stream", self.upstream))
            .header(CONTENT_TYPE, "application/json")
            .body(())
            .expect("a loopback socket address forms a valid HTTP URI");
        call.catalog.clear().await?;
        let body = Bytes::from(payload.to_string());
        let response = upload::send(
            &self.client,
            upstream,
            body,
            &upload::PATIENCE,
            &Arc::default(),
        )
        .await?;
        Ok(response.map(|body| body.map_err(super::BoxError::from).boxed_unsync()))
    }
}
