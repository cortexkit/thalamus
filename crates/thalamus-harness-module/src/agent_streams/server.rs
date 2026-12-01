//! The shared OpenCode 2 server, reached by its state folder (the key its running endpoint
//! is published under) for what a stream's header and a restore need from it: its version,
//! and OpenCode's own session import.
use serde_json::Value;
fn client(server: &str) -> Result<thalamus_harness_opencode::v2::Client, String> {
    crate::opencode2::server_endpoint(server)
        .ok_or_else(|| "the OpenCode 2 server isn't running".to_owned())?
        .client()
        .map_err(|error| error.to_string())
}

/// The version of the running server whose state folder is `server`, as its authenticated
/// `/api/info` reports it.
pub(crate) async fn version(server: &str) -> Result<String, String> {
    client_version(&client(server)?).await
}

pub(crate) async fn client_version(
    client: &thalamus_harness_opencode::v2::Client,
) -> Result<String, String> {
    let body = client
        .get_bytes("/api/info")
        .await
        .map_err(|error| error.to_string())?;
    let info: Value = serde_json::from_slice(&body).map_err(|error| error.to_string())?;
    info["version"]
        .as_str()
        .map(str::to_owned)
        .ok_or_else(|| "the OpenCode 2 server reported no version".to_owned())
}

/// Post `body`, an import request's JSON text, to the server whose state folder is
/// `server`, and answer the reply's `data`. The body goes out exactly as given: a message's
/// stored JSON keeps its keys in their stored order, which decoding it into a `Value`
/// would sort, and the model is sent each tool call's input in that order.
pub(crate) async fn import(server: &str, body: Vec<u8>) -> Result<Value, String> {
    client(server)?
        .session_import(body)
        .await
        .map_err(|error| error.to_string())
}
