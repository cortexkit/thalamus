use super::{RunnerError, ServerEndpoint};
use bytes::Bytes;
use http_body_util::{BodyExt, Full, Limited};
use hyper::{body::Incoming, header, Request, Response, Uri};
use hyper_util::{
    client::legacy::{connect::HttpConnector, Client},
    rt::TokioExecutor,
};
use serde_json::Value;
use std::time::Duration;

pub(super) struct Http {
    base: String,
    authorization: String,
    client: Client<HttpConnector, Full<Bytes>>,
}
impl Http {
    pub fn new(endpoint: ServerEndpoint) -> Result<Self, RunnerError> {
        let uri: Uri = endpoint
            .base_url
            .parse()
            .map_err(|_| RunnerError::InvalidEndpoint)?;
        let host = uri.host().ok_or(RunnerError::InvalidEndpoint)?;
        if uri.scheme_str() != Some("http")
            || !matches!(host, "127.0.0.1" | "[::1]")
            || uri.port_u16().is_none()
            || uri.path() != "/"
            || uri.query().is_some()
            || endpoint.password.is_empty()
        {
            return Err(RunnerError::InvalidEndpoint);
        }
        Ok(Self {
            base: endpoint.base_url.trim_end_matches('/').into(),
            authorization: format!(
                "Basic {}",
                base64(format!("opencode:{}", endpoint.password).as_bytes())
            ),
            client: Client::builder(TokioExecutor::new()).build_http(),
        })
    }
    async fn request(
        &self,
        method: &str,
        path: &str,
        body: Option<Value>,
    ) -> Result<Response<Incoming>, RunnerError> {
        let bytes = body
            .map(|body| serde_json::to_vec(&body))
            .transpose()
            .map_err(|_| RunnerError::InvalidResponse)?
            .unwrap_or_default();
        let request = Request::builder()
            .method(method)
            .uri(format!("{}{path}", self.base))
            .header(header::AUTHORIZATION, &self.authorization)
            .header(header::CONTENT_TYPE, "application/json")
            .body(Full::new(Bytes::from(bytes)))
            .map_err(|_| RunnerError::InvalidResponse)?;
        self.client
            .request(request)
            .await
            .map_err(|_| RunnerError::Transport)
    }
    pub async fn json(
        &self,
        method: &str,
        path: &str,
        body: Option<Value>,
        budget: Duration,
    ) -> Result<Option<Value>, RunnerError> {
        tokio::time::timeout(budget, async {
            let response = self.request(method, path, body).await?;
            if response.status() == 404 {
                return Ok(None);
            }
            if !response.status().is_success() || !json_content_type(&response) {
                return Err(RunnerError::InvalidResponse);
            }
            let bytes = Limited::new(response.into_body(), 8 * 1024 * 1024)
                .collect()
                .await
                .map_err(|_| RunnerError::Transport)?
                .to_bytes();
            Ok(Some(
                serde_json::from_slice(&bytes).map_err(|_| RunnerError::InvalidResponse)?,
            ))
        })
        .await
        .map_err(|_| RunnerError::Transport)?
    }
    pub async fn write(
        &self,
        path: &str,
        body: Value,
        async_prompt: bool,
        budget: Duration,
    ) -> Result<(), RunnerError> {
        tokio::time::timeout(budget, async {
            let response = self.request("POST", path, Some(body)).await?;
            if async_prompt {
                if response.status() != 204 {
                    return Err(RunnerError::InvalidResponse);
                }
                let body = Limited::new(response.into_body(), 1024)
                    .collect()
                    .await
                    .map_err(|_| RunnerError::Transport)?
                    .to_bytes();
                if !body.is_empty() {
                    return Err(RunnerError::InvalidResponse);
                }
            } else {
                if !response.status().is_success() || !json_content_type(&response) {
                    return Err(RunnerError::InvalidResponse);
                }
                let bytes = Limited::new(response.into_body(), 8 * 1024 * 1024)
                    .collect()
                    .await
                    .map_err(|_| RunnerError::Transport)?
                    .to_bytes();
                let row: Value =
                    serde_json::from_slice(&bytes).map_err(|_| RunnerError::InvalidResponse)?;
                if !row["info"].is_object() || !row["parts"].is_array() {
                    return Err(RunnerError::InvalidResponse);
                }
            }
            Ok(())
        })
        .await
        .map_err(|_| RunnerError::Transport)?
    }
    pub async fn stream(&self, budget: Duration) -> Result<Incoming, RunnerError> {
        let response = tokio::time::timeout(budget, self.request("GET", "/event", None))
            .await
            .map_err(|_| RunnerError::Transport)??;
        if !response.status().is_success()
            || response
                .headers()
                .get(header::CONTENT_TYPE)
                .and_then(|v| v.to_str().ok())
                .and_then(|v| v.split(';').next())
                != Some("text/event-stream")
        {
            return Err(RunnerError::InvalidResponse);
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
pub(super) fn segment(text: &str) -> String {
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
fn base64(input: &[u8]) -> String {
    const ALPHABET: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut encoded = String::new();
    for chunk in input.chunks(3) {
        let word = (chunk[0] as u32) << 16
            | (chunk.get(1).copied().unwrap_or(0) as u32) << 8
            | chunk.get(2).copied().unwrap_or(0) as u32;
        encoded.push(ALPHABET[((word >> 18) & 63) as usize] as char);
        encoded.push(ALPHABET[((word >> 12) & 63) as usize] as char);
        encoded.push(if chunk.len() > 1 {
            ALPHABET[((word >> 6) & 63) as usize] as char
        } else {
            '='
        });
        encoded.push(if chunk.len() > 2 {
            ALPHABET[(word & 63) as usize] as char
        } else {
            '='
        });
    }
    encoded
}
