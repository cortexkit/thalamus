//! The holder's plugin listener: the loopback HTTP listener the host's plugin calls, with
//! the bearer token the holder handed the host at launch. Both stay the same for the host's
//! whole life, so a module restart never has to reach into a running host to re-point its
//! plugin.
//!
//! Each request goes to the attached module instance as `plugin_request`, tagged with that
//! instance's generation, and its answer comes back as `plugin_response`. With no instance
//! attached the plugin is answered `503` with `{"error": "recovering"}`, and it tries again
//! later. The one thing the holder answers itself is the host's [`ModelList`].

use super::{limits, process::Holder, protocol::code};
use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::{
    body::{Body, Incoming},
    header, Request, Response,
};
use sha2::Digest;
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
    /// A model list that the host asks for again and again, and the variable that tells it
    /// where.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model_list: Option<ModelList>,
}

/// A file that the holder serves to the host under `/models/api.json` of the plugin listener,
/// as it is at each request. It holds no secret, and the host sends no token for it. The
/// holder serves it rather than the module, so the host gets it during a module restart too.
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub struct ModelList {
    pub file: std::path::PathBuf,
    /// Set on the host to the address that `/api.json` is appended to.
    pub url_variable: String,
}

const MODELS: &str = "/models";

impl PluginLink {
    /// The host's variables that name the listener, which is at `url`.
    pub(crate) fn addresses(&self, url: &str) -> Vec<(&str, String)> {
        let list = self.model_list.as_ref();
        std::iter::once((self.url_variable.as_str(), url.to_owned()))
            .chain(list.map(|list| (list.url_variable.as_str(), format!("{url}{MODELS}"))))
            .collect()
    }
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

/// The answer to a request for `path`, below [`MODELS`], when the host has `known`, the tag of
/// an earlier answer.
fn model_list(file: Option<&std::path::Path>, path: &str, known: Option<&[u8]>) -> PluginAnswer {
    let list = file
        .filter(|_| path == "/api.json")
        .and_then(|file| std::fs::read(file).ok());
    let Some(list) = list else {
        return PluginAnswer::json(404, serde_json::json!({"error": "not_found"}));
    };
    let digest = sha2::Sha256::digest(&list);
    let tag: String = digest[..16].iter().map(|b| format!("{b:02x}")).collect();
    let tag = format!("\"{tag}\"");
    let (status, body) = match known {
        Some(known) if known == tag.as_bytes() => (304, Vec::new()),
        _ => (200, list),
    };
    let headers = vec![
        ("etag".into(), tag),
        ("content-type".into(), "application/json".into()),
    ];
    PluginAnswer {
        status,
        headers,
        body,
    }
}

async fn handle(
    request: Request<Incoming>,
    token: Arc<String>,
    holder: Arc<Holder>,
    budget: Arc<limits::Budget>,
    list: Arc<Option<ModelList>>,
) -> Result<Response<Full<Bytes>>, std::convert::Infallible> {
    if let Some(path) = request.uri().path().strip_prefix(MODELS) {
        let (path, known) = (
            path.to_owned(),
            request.headers().get(header::IF_NONE_MATCH).cloned(),
        );
        let answer = tokio::task::spawn_blocking(move || {
            let file = list.as_ref().as_ref().map(|list| list.file.as_path());
            model_list(file, &path, known.as_ref().map(|tag| tag.as_bytes()))
        });
        let answer = answer.await.unwrap_or_else(|_| PluginAnswer::recovering());
        return Ok(answer.into_response());
    }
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
pub(super) async fn serve(
    listener: tokio::net::TcpListener,
    token: String,
    holder: Arc<Holder>,
    list: Option<ModelList>,
) {
    let list = Arc::new(list);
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
        let list = list.clone();
        tokio::spawn(async move {
            let _slot = slot;
            let service = hyper::service::service_fn(move |request| {
                let (token, holder, budget) = (token.clone(), holder.clone(), budget.clone());
                handle(request, token, holder, budget, list.clone())
            });
            let _ = limits::http()
                .serve_connection(hyper_util::rt::TokioIo::new(stream), service)
                .await;
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_host_gets_the_model_list_as_it_is_now_and_only_when_it_changed() {
        let folder = tempfile::tempdir().unwrap();
        let file = folder.path().join("models.json");
        let ask = |path: &str, known: Option<&str>| {
            let answer = model_list(Some(&file), path, known.map(str::as_bytes));
            let tag = answer.headers.iter().find(|(name, _)| name == "etag");
            (answer.status, tag.map(|(_, tag)| tag.clone()), answer.body)
        };
        assert_eq!(ask("/api.json", None).0, 404, "no list yet");
        std::fs::write(&file, "one").unwrap();
        let (status, tag, body) = ask("/api.json", None);
        assert_eq!((status, body.as_slice()), (200, &b"one"[..]));
        let same = ask("/api.json", tag.as_deref());
        assert_eq!(same, (304, tag.clone(), Vec::new()));
        std::fs::write(&file, "two").unwrap();
        let (status, newer, body) = ask("/api.json", tag.as_deref());
        assert_eq!((status, body.as_slice()), (200, &b"two"[..]));
        assert_ne!(newer, tag);
        // OpenCode asks for its own newer form first, and takes the older one after a 404.
        assert_eq!(ask("/experimental/v2.0/api.json", None).0, 404);
        assert_eq!(model_list(None, "/api.json", None).status, 404);
    }

    #[test]
    fn the_host_is_told_the_list_s_address_only_when_there_is_one() {
        let mut link = PluginLink {
            url_variable: "LINK".into(),
            ..PluginLink::default()
        };
        let url = "http://127.0.0.1:9";
        assert_eq!(link.addresses(url), [("LINK", url.to_owned())]);
        link.model_list = Some(ModelList {
            file: "models.json".into(),
            url_variable: "MODELS".into(),
        });
        let list = ("MODELS", format!("{url}/models"));
        assert_eq!(link.addresses(url), [("LINK", url.to_owned()), list]);
    }
}
