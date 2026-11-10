//! The shared OpenCode 2 server, reached by its state folder (the key its running endpoint
//! is published under) for what a stream's header and a restore need from it: its version,
//! and OpenCode's own session import.
use serde_json::Value;
use std::time::Duration;

/// OpenCode 2.2.3's import route: it creates the session through OpenCode's own session
/// creation, so nothing writes OpenCode's database but OpenCode.
const IMPORT_PATH: &str = "/api/experimental/session/import";

/// How long one import may take: a head's whole history is posted in one request.
const IMPORT_BUDGET: Duration = Duration::from_secs(300);

/// The largest answer an import is read up to; it answers the created session's info.
const REPLY_CAP: usize = 8 * 1024 * 1024;

fn endpoint(server: &str) -> Result<thalamus_harness_opencode::http::ServerEndpoint, String> {
    crate::opencode2::server_endpoint(server)
        .ok_or_else(|| "the OpenCode 2 server isn't running".to_owned())
}

/// The version of the running server whose state folder is `server`, as its authenticated
/// `/api/info` reports it.
pub(crate) async fn version(server: &str) -> Result<String, String> {
    let endpoint = endpoint(server)?;
    thalamus_harness_opencode::host::ServerEndpoint {
        base_url: endpoint.base_url,
        password: endpoint.password,
    }
    .health_version()
    .await
    .map_err(|error| error.to_string())
}

/// Post `body`, an import request's JSON text, to the server whose state folder is
/// `server`, and answer the reply's `data`. The body goes out exactly as given: a message's
/// stored JSON keeps its keys in their stored order, which decoding it into a `Value`
/// would sort, and the model is sent each tool call's input in that order.
pub(crate) async fn import(server: &str, body: Vec<u8>) -> Result<Value, String> {
    use base64::Engine;
    use http_body_util::{BodyExt, Full, Limited};
    let endpoint = endpoint(server)?;
    let client: hyper_util::client::legacy::Client<_, Full<bytes::Bytes>> =
        hyper_util::client::legacy::Client::builder(hyper_util::rt::TokioExecutor::new())
            .build_http();
    let authorization = format!(
        "Basic {}",
        base64::engine::general_purpose::STANDARD.encode(format!("opencode:{}", endpoint.password))
    );
    let request = hyper::Request::builder()
        .method("POST")
        .uri(format!(
            "{}{IMPORT_PATH}",
            endpoint.base_url.trim_end_matches('/')
        ))
        .header(hyper::header::AUTHORIZATION, authorization)
        .header(hyper::header::CONTENT_TYPE, "application/json")
        .body(Full::new(bytes::Bytes::from(body)))
        .map_err(|error| error.to_string())?;
    let answered = async {
        let response = client
            .request(request)
            .await
            .map_err(|error| error.to_string())?;
        let status = response.status();
        let reply = Limited::new(response.into_body(), REPLY_CAP)
            .collect()
            .await
            .map_err(|error| error.to_string())?
            .to_bytes();
        Ok::<_, String>((status, reply))
    };
    let (status, reply) = tokio::time::timeout(IMPORT_BUDGET, answered)
        .await
        .map_err(|_| "the import took too long".to_owned())??;
    if !status.is_success() {
        let shown = &reply[..reply.len().min(512)];
        return Err(format!(
            "the import answered {status}: {}",
            String::from_utf8_lossy(shown)
        ));
    }
    let reply: Value = serde_json::from_slice(&reply).map_err(|error| error.to_string())?;
    Ok(reply.get("data").cloned().unwrap_or(Value::Null))
}
