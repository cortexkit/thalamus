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

/// The largest reply [`Http::json`] takes.
const JSON_BYTES: usize = 8 * 1024 * 1024;

pub(crate) struct Http {
    base: String,
    authorization: String,
    /// The OpenCode location every request is served in: the host's private session
    /// folder, never the caller's project.
    directory: Option<String>,
    client: Client<HttpConnector, Full<Bytes>>,
}
impl Http {
    pub(crate) fn new(
        endpoint: ServerEndpoint,
        directory: Option<String>,
    ) -> Result<Self, RunnerError> {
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
            directory,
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
        let mut request = Request::builder()
            .method(method)
            .uri(format!("{}{path}", self.base))
            .header(header::AUTHORIZATION, &self.authorization)
            .header(header::CONTENT_TYPE, "application/json");
        if let Some(directory) = &self.directory {
            request = request.header("x-opencode-directory", directory);
        }
        let request = request
            .body(Full::new(Bytes::from(bytes)))
            .map_err(|_| RunnerError::InvalidResponse)?;
        self.client
            .request(request)
            .await
            .map_err(|_| RunnerError::Transport)
    }
    pub(crate) async fn history_json(
        &self,
        path: &str,
        budget: Duration,
    ) -> Result<Option<Value>, RunnerError> {
        self.json_mode("GET", path, None, budget, true, JSON_BYTES)
            .await
    }
    pub(crate) async fn json(
        &self,
        method: &str,
        path: &str,
        body: Option<Value>,
        budget: Duration,
    ) -> Result<Option<Value>, RunnerError> {
        self.json_mode(method, path, body, budget, false, JSON_BYTES)
            .await
    }
    /// [`Self::json`] for a reply of up to `cap` bytes; a larger one is refused as
    /// [`RunnerError::TooLarge`], so the caller can ask for less.
    pub(crate) async fn json_capped(
        &self,
        path: &str,
        budget: Duration,
        cap: usize,
    ) -> Result<Option<Value>, RunnerError> {
        self.json_mode("GET", path, None, budget, false, cap).await
    }
    /// The response body exactly as the host sent it, for readers that must pass host
    /// rows on without re-encoding them. `None` when the host answers 404.
    pub(crate) async fn raw_json(
        &self,
        path: &str,
        budget: Duration,
    ) -> Result<Option<Bytes>, RunnerError> {
        tokio::time::timeout(budget, async {
            let response = self.request("GET", path, None).await?;
            if response.status() == 404 {
                return Ok(None);
            }
            if !response.status().is_success() || !json_content_type(&response) {
                return Err(RunnerError::InvalidResponse);
            }
            Ok(Some(
                Limited::new(response.into_body(), 2 * 256 * 1024 * 1024 + 1024 * 1024)
                    .collect()
                    .await
                    .map_err(|_| RunnerError::Transport)?
                    .to_bytes(),
            ))
        })
        .await
        .map_err(|_| RunnerError::Transport)?
    }
    async fn json_mode(
        &self,
        method: &str,
        path: &str,
        body: Option<Value>,
        budget: Duration,
        preserve: bool,
        cap: usize,
    ) -> Result<Option<Value>, RunnerError> {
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
                return Err(RunnerError::InvalidResponse);
            }
            let bytes = Limited::new(response.into_body(), cap)
                .collect()
                .await
                .map_err(|error| {
                    if error.is::<http_body_util::LengthLimitError>() {
                        RunnerError::TooLarge
                    } else {
                        RunnerError::Transport
                    }
                })?
                .to_bytes();
            Ok(Some(
                (if preserve {
                    thalamus_harness::read_surface::decode_host_history(&bytes)
                } else {
                    serde_json::from_slice(&bytes)
                })
                .map_err(|_| RunnerError::InvalidResponse)?,
            ))
        })
        .await
        .map_err(|_| RunnerError::Transport)?
    }
    pub(crate) async fn write(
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
    pub(crate) async fn stream(&self, budget: Duration) -> Result<Incoming, RunnerError> {
        self.stream_at("/event", budget).await
    }
    /// The server-sent event stream at `path`.
    pub(crate) async fn stream_at(
        &self,
        path: &str,
        budget: Duration,
    ) -> Result<Incoming, RunnerError> {
        let response = tokio::time::timeout(budget, self.request("GET", path, None))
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

#[cfg(test)]
mod directory_tests {
    use super::*;
    #[tokio::test]
    async fn session_folder_header_is_sent_on_every_session_request() {
        use hyper::service::service_fn;
        use hyper_util::rt::TokioIo;
        use std::sync::{Arc, Mutex};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let seen = Arc::new(Mutex::new(Vec::new()));
        let received = seen.clone();
        let address = listener.local_addr().unwrap();
        let task = tokio::spawn(async move {
            loop {
                let (socket, _) = listener.accept().await.unwrap();
                let received = received.clone();
                tokio::spawn(async move {
                    let service = service_fn(move |request: Request<Incoming>| {
                        received.lock().unwrap().push((
                            request.uri().path().to_owned(),
                            request
                                .headers()
                                .get("x-opencode-directory")
                                .and_then(|v| v.to_str().ok())
                                .map(str::to_owned),
                        ));
                        async {
                            Ok::<_, std::convert::Infallible>(Response::new(Full::new(
                                Bytes::from_static(b"{}"),
                            )))
                        }
                    });
                    let _ = hyper::server::conn::http1::Builder::new()
                        .serve_connection(TokioIo::new(socket), service)
                        .await;
                });
            }
        });
        let http = Http::new(
            ServerEndpoint {
                base_url: format!("http://{address}"),
                password: "private".into(),
            },
            Some("/state/launch-a/work".into()),
        )
        .unwrap();
        let requests = [
            ("POST", "/session"),
            ("GET", "/session/ses_one"),
            ("GET", "/session/status"),
            ("GET", "/session/ses_one/message"),
            ("GET", "/session/ses_one/message/msg_one"),
            ("POST", "/session/ses_one/prompt_async"),
            ("POST", "/session/ses_one/message"),
            ("POST", "/session/ses_one/abort"),
            ("GET", "/event"),
        ];
        for (method, path) in requests {
            http.request(method, path, None)
                .await
                .unwrap()
                .into_body()
                .collect()
                .await
                .unwrap();
        }
        task.abort();
        let seen = seen.lock().unwrap();
        assert_eq!(seen.len(), requests.len());
        for (path, root) in seen.iter() {
            assert_eq!(
                root.as_deref(),
                Some("/state/launch-a/work"),
                "session folder header missing on {path}"
            );
        }
    }
}
