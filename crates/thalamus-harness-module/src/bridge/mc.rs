use super::*;
use crate::mc_relay::{Code, Reply, MAX_BYTES};

fn error(code: Code) -> Response<Full<Bytes>> {
    response(StatusCode::OK, json!({"source":"relay","code":code}))
}

/// Metadata lives in headers so even non-UTF-8 MC envelopes stay opaque.
pub(super) async fn exchange(
    launch: &Mutex<LaunchState>,
    request: Request<Incoming>,
) -> Response<Full<Bytes>> {
    let header = |name| request.headers().get(name).and_then(|v| v.to_str().ok());
    let (Some(session), Some(id)) = (
        header("x-thalamus-session"),
        header("x-thalamus-request-id"),
    ) else {
        return error(Code::RelayUnavailable);
    };
    if !valid_id(&json!(session)) || !uuid(&json!(id)) || request.method() != "POST" {
        return error(Code::RelayUnavailable);
    }
    let relay = {
        let Ok(launch) = launch.lock() else {
            return error(Code::RelayUnavailable);
        };
        if !launch.active || launch.session.as_deref() != Some(session) {
            return response(StatusCode::UNAUTHORIZED, json!({"error":"not_admitted"}));
        }
        let Some(relay) = launch.mc_relay.clone() else {
            return error(Code::RelayUnavailable);
        };
        relay
    };
    if request.uri().path() == "/bridge/v2/mc/cancel" {
        relay.cancel(id);
        return response(StatusCode::OK, json!({"accepted":true}));
    }
    if request.uri().path() != "/bridge/v2/mc/request"
        || header("content-type") != Some("application/octet-stream")
        || !header("x-thalamus-project-root").is_some_and(|root| relay.accepts_root(root))
    {
        return error(Code::RelayUnavailable);
    }
    let Some(deadline_ms) = header("x-thalamus-deadline-ms").and_then(|s| s.parse::<u64>().ok())
    else {
        return error(Code::RelayUnavailable);
    };
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis();
    if u128::from(deadline_ms) <= now {
        return error(Code::Deadline);
    }
    let Some(deadline) =
        tokio::time::Instant::now().checked_add(Duration::from_millis(deadline_ms - now as u64))
    else {
        return error(Code::RelayUnavailable);
    };
    let session = session.to_owned();
    let id = id.to_owned();
    let body = tokio::time::timeout_at(
        deadline.min(tokio::time::Instant::now() + Duration::from_secs(1)),
        Limited::new(request.into_body(), MAX_BYTES).collect(),
    )
    .await;
    let bytes = match body {
        Ok(Ok(body)) => body.to_bytes().to_vec(),
        Err(_) if tokio::time::Instant::now() >= deadline => return error(Code::Deadline),
        _ => return error(Code::RelayUnavailable),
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
