//! The authenticated loopback HTTP client an OpenCode server is called through.
use base64::Engine;
use bytes::Bytes;
use http_body_util::{BodyExt, Full, Limited};
use hyper::{body::Incoming, header, Request, Response, Uri};
use hyper_util::{
    client::legacy::{connect::HttpConnector, Client},
    rt::TokioExecutor,
};
use serde_json::Value;
use std::time::Duration;

/// An authenticated loopback HTTP address. Connecting grants no authority to kill the server.
/// Passwords are never debug-printed.
#[derive(Clone)]
pub struct ServerEndpoint {
    pub base_url: String,
    pub password: String,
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
}
impl std::fmt::Display for ClientError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "OpenCode client: {self:?}")
    }
}
impl std::error::Error for ClientError {}

/// The largest reply [`Http::json`] takes.
const JSON_BYTES: usize = 8 * 1024 * 1024;

pub(crate) struct Http {
    base: String,
    authorization: String,
    client: Client<HttpConnector, Full<Bytes>>,
}
impl Http {
    pub(crate) fn new(endpoint: ServerEndpoint) -> Result<Self, ClientError> {
        let uri: Uri = endpoint
            .base_url
            .parse()
            .map_err(|_| ClientError::InvalidEndpoint)?;
        let host = uri.host().ok_or(ClientError::InvalidEndpoint)?;
        if uri.scheme_str() != Some("http")
            || !matches!(host, "127.0.0.1" | "[::1]")
            || uri.port_u16().is_none()
            || uri.path() != "/"
            || uri.query().is_some()
            || endpoint.password.is_empty()
        {
            return Err(ClientError::InvalidEndpoint);
        }
        Ok(Self {
            base: endpoint.base_url.trim_end_matches('/').into(),
            authorization: format!(
                "Basic {}",
                base64::engine::general_purpose::STANDARD
                    .encode(format!("opencode:{}", endpoint.password))
            ),
            client: Client::builder(TokioExecutor::new()).build_http(),
        })
    }
    async fn request(
        &self,
        method: &str,
        path: &str,
        body: Option<Value>,
    ) -> Result<Response<Incoming>, ClientError> {
        let bytes = body
            .map(|body| serde_json::to_vec(&body))
            .transpose()
            .map_err(|_| ClientError::InvalidResponse)?
            .unwrap_or_default();
        let request = Request::builder()
            .method(method)
            .uri(format!("{}{path}", self.base))
            .header(header::AUTHORIZATION, &self.authorization)
            .header(header::CONTENT_TYPE, "application/json")
            .body(Full::new(Bytes::from(bytes)))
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
        self.json_mode(method, path, body, budget, JSON_BYTES).await
    }
    /// [`Self::json`] for a reply of up to `cap` bytes; a larger one is refused as
    /// [`ClientError::TooLarge`], so the caller can ask for less.
    pub(crate) async fn json_capped(
        &self,
        path: &str,
        budget: Duration,
        cap: usize,
    ) -> Result<Option<Value>, ClientError> {
        self.json_mode("GET", path, None, budget, cap).await
    }
    /// The response body exactly as the server sent it, for readers that must pass its
    /// rows on without re-encoding them (re-encoding would reorder an object's keys).
    /// `None` when the server answers 404; a reply over `cap` bytes is refused as
    /// [`ClientError::TooLarge`].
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
                return Err(ClientError::InvalidResponse);
            }
            Ok(Some(
                Limited::new(response.into_body(), cap)
                    .collect()
                    .await
                    .map_err(|error| {
                        if error.is::<http_body_util::LengthLimitError>() {
                            ClientError::TooLarge
                        } else {
                            ClientError::Transport
                        }
                    })?
                    .to_bytes(),
            ))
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
    ) -> Result<Option<Value>, ClientError> {
        tokio::time::timeout(budget, async {
            let response = self.request(method, path, body).await?;
            if response.status() == 404 {
                return Ok(None);
            }
            // A route that answers with no content (OpenCode 2's deletes and commits)
            // succeeded with nothing to decode.
            if response.status() == 204 {
                return Ok(Some(Value::Null));
            }
            if !response.status().is_success() || !json_content_type(&response) {
                return Err(ClientError::InvalidResponse);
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
            Ok(Some(
                serde_json::from_slice(&bytes).map_err(|_| ClientError::InvalidResponse)?,
            ))
        })
        .await
        .map_err(|_| ClientError::Transport)?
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
