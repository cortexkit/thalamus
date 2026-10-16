use super::*;
use crate::mc_relay::{Code, Diagnostics, Failure, Reply, MAX_BYTES};

fn error(code: Code) -> Response<Full<Bytes>> {
    response(StatusCode::OK, json!({"source":"relay","code":code}))
}
fn unavailable(reason: &'static str) -> Response<Full<Bytes>> {
    error(Diagnostics::default().record(Failure::new(reason)))
}

/// Metadata lives in headers so even non-UTF-8 MC envelopes stay opaque.
pub(super) async fn exchange(
    launch: &Mutex<LaunchState>,
    request: Request<&mut upload::Upload>,
) -> Response<Full<Bytes>> {
    let header = |name| request.headers().get(name).and_then(|v| v.to_str().ok());
    let (Some(session), Some(id)) = (
        header("x-thalamus-session"),
        header("x-thalamus-request-id"),
    ) else {
        return unavailable("http_metadata_missing");
    };
    if !valid_id(&json!(session)) || !uuid(&json!(id)) || request.method() != "POST" {
        return unavailable("http_metadata_invalid");
    }
    let relay = {
        let Ok(launch) = launch.lock() else {
            return unavailable("launch_lock");
        };
        if !launch.active || launch.session.as_deref() != Some(session) {
            if let Some(relay) = &launch.mc_relay {
                relay.failure("session_not_admitted");
            }
            return response(StatusCode::UNAUTHORIZED, json!({"error":"not_admitted"}));
        }
        let Some(relay) = launch.mc_relay.clone() else {
            return unavailable("relay_not_configured");
        };
        relay
    };
    if request.uri().path() == "/bridge/v2/mc/cancel" {
        relay.cancel(id);
        return response(StatusCode::OK, json!({"accepted":true}));
    }
    if request.uri().path() != "/bridge/v2/mc/request"
        || header("content-type") != Some("application/octet-stream")
    {
        return error(relay.failure("http_request_type"));
    }
    let Some(root) = header("x-thalamus-project-root") else {
        return error(relay.failure("root_header_missing"));
    };
    if !relay.accepts_root(root) {
        return error(relay.failure("root_mismatch"));
    }
    let Some(deadline_ms) = header("x-thalamus-deadline-ms").and_then(|s| s.parse::<u64>().ok())
    else {
        return error(relay.failure("deadline_header_invalid"));
    };
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis();
    if u128::from(deadline_ms) <= now {
        return error(relay.local_failure("request_deadline", Code::Deadline));
    }
    let Some(deadline) =
        tokio::time::Instant::now().checked_add(Duration::from_millis(deadline_ms - now as u64))
    else {
        return error(relay.failure("deadline_overflow"));
    };
    let session = session.to_owned();
    let id = id.to_owned();
    let body = tokio::time::timeout_at(
        deadline.min(tokio::time::Instant::now() + Duration::from_secs(1)),
        Limited::new(request.into_body().take(), MAX_BYTES).collect(),
    )
    .await;
    let bytes = match body {
        Ok(Ok(body)) => body.to_bytes().to_vec(),
        Err(_) if tokio::time::Instant::now() >= deadline => {
            return error(relay.local_failure("request_deadline", Code::Deadline))
        }
        Err(_) => return error(relay.failure("body_receive_timeout")),
        Ok(Err(_)) => return error(relay.failure("body_receive")),
    };
    let (source, bytes) = match relay.request(&session, &id, bytes, deadline).await {
        Ok(Reply::Answer(bytes)) => ("answer", bytes),
        Ok(Reply::Module(bytes)) => ("module", bytes),
        Err(code) => return error(code),
    };
    Response::builder()
        .status(StatusCode::OK)
        .header("content-type", "application/octet-stream")
        .header("x-thalamus-mc-source", source)
        .body(Full::new(Bytes::from(bytes)))
        .expect("MC reply headers")
}
