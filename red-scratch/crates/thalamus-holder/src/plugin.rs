//! The holder's plugin listener: the loopback HTTP listener the host's plugin calls, with
//! the bearer token the holder handed the host at launch. Both stay the same for the host's
//! whole life, so a module restart never has to reach into a running host to re-point its
//! plugin.
//!
//! Each request goes to the attached module instance as `plugin_request`, tagged with that
//! instance's generation, and its answer comes back as `plugin_response`. With no instance
//! attached the plugin is answered `503` with `{"error": "recovering"}`, and it tries again
//! later.

use super::{limits, process::Holder, protocol::code};
use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::{
    body::{Body, Incoming},
    header, Request, Response,
};
use std::sync::Arc;
use std::time::Duration;

/// The largest request body the plugin may send. The holder passes each request to the
/// attached instance on one control line, base64-encoded (4/3 larger) beside its headers,
/// and a line may be at most [`super::protocol::MAX_LINE`] (16 MiB): 11 MiB encodes to
/// under 15 MiB, which leaves the headers room.
pub(crate) const PLUGIN_BODY_BYTES: usize = 11 << 20;
const CONNECTIONS: usize = 64;
const REQUESTS: usize = 32;
const REQUEST_BYTES: usize = 96 << 20;
// Longer than the plugin's ordinary route and tool deadlines. A disconnected plugin
// gives up its reservation immediately; a peer that stays connected cannot hold it forever.
const ANSWER_WITHIN: Duration = Duration::from_secs(15 * 60);

/// Where the host's plugin finds the holder's plugin listener: the environment variables the
/// holder sets on the host for its address (`http://127.0.0.1:<port>`) and its token.
#[derive(Clone, Debug, Default, serde::Serialize, serde::Deserialize)]
pub struct PluginLink {
    pub url_variable: String,
    pub token_variable: String,
    /// When set, the token reaches the host through an inherited pipe instead, and this
    /// variable names the pipe's descriptor; `token_variable` is then not set. A host's
    /// tools inherit its environment, so a token there is readable by any command a model
    /// runs, while the plugin reads the pipe once at load and closes it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub token_fd_variable: Option<String>,
    /// The token isn't handed to the host at all: only the listener's address is set. For
    /// a host whose plugin doesn't read the token yet, so no command the host runs can
    /// inherit a token nothing would close.
    #[serde(default)]
    pub withhold_token: bool,
}

/// The response headers that tell the plugin how long its request spent in the holder, in
/// microseconds: receiving the request's body after its head, and waiting for the attached
/// module instance's answer. With the time the plugin measures around the whole request
/// and the time the module logs for its own part, they show where a slow request waited.
pub(crate) const BODY_MICROS_HEADER: &str = "x-thalamus-holder-body-us";
pub(crate) const FORWARD_MICROS_HEADER: &str = "x-thalamus-holder-forward-us";

/// An answer for the plugin.
#[derive(Debug)]
pub(crate) struct PluginAnswer {
    pub status: u16,
    pub headers: Vec<(String, String)>,
    pub body: Vec<u8>,
}

impl PluginAnswer {
    /// No module instance is attached to answer.
    pub fn recovering() -> Self {
        Self::json(503, serde_json::json!({"error": "recovering"}))
    }

    fn json(status: u16, body: serde_json::Value) -> Self {
        Self {
            status,
            headers: vec![("content-type".into(), "application/json".into())],
            body: body.to_string().into_bytes(),
        }
    }

    fn into_response(self) -> Response<Full<Bytes>> {
        let mut response = Response::builder().status(self.status);
        for (name, value) in &self.headers {
            // The holder frames the body itself.
            if matches!(
                name.to_ascii_lowercase().as_str(),
                "content-length" | "transfer-encoding" | "connection"
            ) {
                continue;
            }
            response = response.header(name, value);
        }
        response
            .body(Full::new(Bytes::from(self.body)))
            .unwrap_or_else(|_| {
                let mut fallback = Response::new(Full::new(Bytes::new()));
                *fallback.status_mut() = hyper::StatusCode::BAD_GATEWAY;
                fallback
            })
    }
}

async fn handle(
    request: Request<Incoming>,
    token: Arc<String>,
    holder: Arc<Holder>,
    budget: Arc<limits::Budget>,
) -> Result<Response<Full<Bytes>>, std::convert::Infallible> {
    let authorized = request
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.strip_prefix("Bearer "))
        .is_some_and(|given| super::secret::same_secret(&token, given));
    if !authorized {
        return Ok(reject(
            401,
            "unauthorized",
            "authorization bearer token does not match",
        ));
    }
    let announced = request.body().size_hint().upper();
    if announced.is_some_and(|bytes| bytes > PLUGIN_BODY_BYTES as u64) {
        return Ok(reject(
            413,
            "too_large",
            "request body exceeds the plugin byte limit",
        ));
    }
    let body_limit = announced.map_or(PLUGIN_BODY_BYTES, |bytes| bytes as usize);
    // Account for the raw body, base64 pending request and the serialized control line.
    // A chunked body reserves as if it were full size until its size is known.
    let Some(reservation) = budget.reserve(body_limit * 5 + 4 * limits::HTTP_BUFFER_BYTES) else {
        return Ok(reject(
            503,
            code::REQUEST_BUDGET,
            "the plugin listener has no free request slots or bytes",
        ));
    };
    // The request's head has arrived; its body may still be on its way.
    let head_at = std::time::Instant::now();
    let method = request.method().to_string();
    let path = request
        .uri()
        .path_and_query()
        .map_or_else(|| "/".to_owned(), ToString::to_string);
    let headers: Vec<(String, String)> = request
        .headers()
        .iter()
        .filter(|(name, _)| **name != header::AUTHORIZATION && **name != header::HOST)
        .filter_map(|(name, value)| {
            value
                .to_str()
                .ok()
                .map(|value| (name.to_string(), value.to_owned()))
        })
        .collect();
    let body = match tokio::time::timeout(
        limits::BODY_WITHIN,
        read_body(request.into_body(), body_limit),
    )
    .await
    {
        Ok(Ok(body)) => body,
        Ok(Err(code)) => {
            return Ok(reject(
                413,
                code,
                "the plugin request body could not be read within its byte limit",
            ))
        }
        Err(_) => {
            return Ok(reject(
                408,
                "body_timeout",
                "the plugin request body did not arrive in time",
            ))
        }
    };
    let body_micros = head_at.elapsed().as_micros();
    let forwarded_at = std::time::Instant::now();
    let Some(answer) = holder.forward_plugin(method, path, headers, &body, Arc::new(reservation))
    else {
        return Ok(PluginAnswer::recovering().into_response());
    };
    drop(body);
    let mut response = match tokio::time::timeout(ANSWER_WITHIN, answer.receive()).await {
        Ok(answer) => answer
            .unwrap_or_else(PluginAnswer::recovering)
            .into_response(),
        Err(_) => {
            return Ok(reject(
                503,
                "answer_timeout",
                "the module did not answer the plugin request in time",
            ))
        }
    };
    for (name, micros) in [
        (BODY_MICROS_HEADER, body_micros),
        (FORWARD_MICROS_HEADER, forwarded_at.elapsed().as_micros()),
    ] {
        response
            .headers_mut()
            .insert(name, header::HeaderValue::from(micros as u64));
    }
    Ok(response)
}

fn reject(status: u16, code: &str, message: &str) -> Response<Full<Bytes>> {
    let mut response = PluginAnswer::json(
        status,
        serde_json::json!({"error": code, "message": message}),
    )
    .into_response();
    response.headers_mut().insert(
        header::CONNECTION,
        header::HeaderValue::from_static("close"),
    );
    response
}

async fn read_body(mut source: Incoming, limit: usize) -> Result<Vec<u8>, &'static str> {
    let mut body = Vec::new();
    while let Some(frame) = source.frame().await {
        if let Ok(data) = frame.map_err(|_| "body_incomplete")?.into_data() {
            if data.len() > limit - body.len() {
                return Err("too_large");
            }
            body.extend_from_slice(&data);
        }
    }
    Ok(body)
}

/// Serve the plugin on `listener` for as long as the holder runs.
pub(super) async fn serve(listener: tokio::net::TcpListener, token: String, holder: Arc<Holder>) {
    let token = Arc::new(token);
    let slots = Arc::new(tokio::sync::Semaphore::new(CONNECTIONS));
    let budget = Arc::new(limits::Budget::new(REQUESTS, REQUEST_BYTES));
    loop {
        let Ok((stream, _)) = listener.accept().await else {
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            continue;
        };
        let Some((stream, slot)) = limits::http_slot(&slots, stream) else {
            continue;
        };
        let (token, holder, budget) = (token.clone(), holder.clone(), budget.clone());
        tokio::spawn(async move {
            let _slot = slot;
            let service = hyper::service::service_fn(move |request| {
                handle(request, token.clone(), holder.clone(), budget.clone())
            });
            let _ = limits::http()
                .serve_connection(hyper_util::rt::TokioIo::new(stream), service)
                .await;
        });
    }
}
