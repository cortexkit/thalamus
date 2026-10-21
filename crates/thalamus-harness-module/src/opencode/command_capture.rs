//! Test-build observation of the private host's actual command menu, never a
//! synthesized empty menu. Credentials stay in memory, outside capture files.
use base64::Engine;
use bytes::Bytes;
use http_body_util::{BodyExt, Empty, Limited};
use hyper::{header, Request};
use hyper_util::{client::legacy::Client, rt::TokioExecutor};
use serde_json::{json, Value};
use std::{io::Write, os::unix::fs::OpenOptionsExt, path::Path, time::Duration};
use thalamus_harness_opencode::host::ServerEndpoint;

async fn command_names(
    endpoint: &ServerEndpoint,
    root: Option<&Path>,
) -> Result<Vec<String>, &'static str> {
    let mut request = Request::builder()
        .method("GET")
        .uri(format!(
            "{}/command",
            endpoint.base_url.trim_end_matches('/')
        ))
        .header(
            header::AUTHORIZATION,
            format!(
                "Basic {}",
                base64::engine::general_purpose::STANDARD
                    .encode(format!("opencode:{}", endpoint.password))
            ),
        );
    if let Some(root) = root {
        request = request.header(
            "x-opencode-directory",
            root.to_str().ok_or("project root is not UTF-8")?,
        );
    }
    let request = request
        .body(Empty::<Bytes>::new())
        .map_err(|_| "invalid command-list request")?;
    let client = Client::builder(TokioExecutor::new()).build_http();
    let response = client
        .request(request)
        .await
        .map_err(|_| "host command-list request failed")?;
    if !response.status().is_success() {
        return Err("host command-list endpoint refused");
    }
    let bytes = Limited::new(response.into_body(), 1024 * 1024)
        .collect()
        .await
        .map_err(|_| "host command-list body unavailable")?
        .to_bytes();
    let wire: Value =
        serde_json::from_slice(&bytes).map_err(|_| "host command-list body is not JSON")?;
    wire.as_array()
        .ok_or("host command-list body is not an array")?
        .iter()
        .map(|command| {
            command["name"]
                .as_str()
                .map(str::to_owned)
                .ok_or("host command has no name")
        })
        .collect()
}

pub(super) async fn record(key: &str, endpoint: &ServerEndpoint, root: Option<&Path>) {
    let Some(dir) = std::env::var_os(crate::runner::crash_hook::CRASH_DIR_ENV) else {
        return;
    };
    let dir = Path::new(&dir);
    if !crate::runner::crash_hook::owner_only(dir) {
        return;
    }
    let observation =
        match tokio::time::timeout(Duration::from_secs(2), command_names(endpoint, root)).await {
            Ok(Ok(commands)) => json!({"key":key,"commands":commands}),
            Ok(Err(error)) => json!({"key":key,"error":error}),
            Err(_) => json!({"key":key,"error":"host command-list request timed out"}),
        };
    if let Ok(mut file) = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .mode(0o600)
        .open(dir.join("runner-host-commands.jsonl"))
    {
        let _ = writeln!(file, "{observation}");
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    #[tokio::test]
    async fn host_command_observation_reads_actual_endpoint_and_rejects_bad_shapes() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            for reply in [
                r#"[{"name":"ctx-status"},{"name":"conformance-tools-ctx-wrapup"}]"#,
                r#"{"commands":[]}"#,
                r#"[{"description":"no name"}]"#,
            ] {
                let (mut stream, _) = listener.accept().await.unwrap();
                let mut bytes = Vec::new();
                while !bytes.windows(4).any(|window| window == b"\r\n\r\n") {
                    let mut chunk = [0; 1024];
                    let count = stream.read(&mut chunk).await.unwrap();
                    assert!(count > 0);
                    bytes.extend_from_slice(&chunk[..count]);
                }
                let request = String::from_utf8_lossy(&bytes).to_lowercase();
                assert!(request.starts_with("get /command http/1.1\r\n"));
                assert!(request.contains("x-opencode-directory: /private/project"));
                assert!(request.contains("authorization: basic b3blbmnvzgu6c2vjcmv0"));
                stream.write_all(format!("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{reply}",reply.len()).as_bytes()).await.unwrap();
            }
        });
        let endpoint = ServerEndpoint {
            base_url: format!("http://{address}"),
            password: "secret".into(),
            lane: thalamus_harness_opencode::host::HostLane::V1,
        };
        assert_eq!(
            command_names(&endpoint, Some(Path::new("/private/project")))
                .await
                .unwrap(),
            ["ctx-status", "conformance-tools-ctx-wrapup"]
        );
        assert_eq!(
            command_names(&endpoint, Some(Path::new("/private/project")))
                .await
                .unwrap_err(),
            "host command-list body is not an array"
        );
        assert_eq!(
            command_names(&endpoint, Some(Path::new("/private/project")))
                .await
                .unwrap_err(),
            "host command has no name"
        );
        server.await.unwrap();
    }
}
