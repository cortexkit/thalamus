//! Limits on receiving a Claude Code request, shared by the gateway's connections.

use super::{GatewayBody, Refusal};
use bytes::Bytes;
use http_body_util::BodyExt;
use hyper::{
    body::{Body, Incoming},
    header::{HeaderValue, CONNECTION},
    Response, StatusCode,
};
use std::{sync::Arc, time::Duration};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

/// Hyper can read past the end of the headers in the same read. Bound that read-ahead
/// even when the peer sends its headers and body together before authentication.
pub(super) const READ_BUFFER_BYTES: usize = 8 * 1024;
/// How long an idle or partially written request header can hold a connection slot.
pub(super) const HEADER_TIMEOUT: Duration = Duration::from_secs(10);
/// The largest single request body the gateway reads.
pub(super) const MAX_REQUEST_BODY: usize = 64 * 1024 * 1024;
/// The total request body bytes the gateway can buffer across its connections.
const BODY_BUDGET: usize = 2 * MAX_REQUEST_BODY;
const BODY_TIMEOUT: Duration = Duration::from_secs(30);

#[derive(Clone)]
pub(super) struct Budget(Arc<Semaphore>);

impl Budget {
    pub(super) fn new() -> Self {
        Self(Arc::new(Semaphore::new(BODY_BUDGET)))
    }

    pub(super) async fn collect(
        &self,
        mut body: Incoming,
    ) -> Result<(Bytes, OwnedSemaphorePermit), Refusal> {
        // A chunked upload has no declared length: reserve its full allowance before
        // reading. Waiting for capacity with part of a body would let uploads deadlock.
        let limit = body.size_hint().exact().unwrap_or(MAX_REQUEST_BODY as u64);
        if limit > MAX_REQUEST_BODY as u64 {
            return Err(Refusal::too_large());
        }
        let permit = self
            .0
            .clone()
            .try_acquire_many_owned(limit as u32)
            .map_err(|_| {
                Refusal::new(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "overloaded_error",
                    "request_body_budget_exhausted: the shared request.body byte budget is busy",
                    true,
                )
            })?;
        let limit = limit as usize;
        let bytes = tokio::time::timeout(BODY_TIMEOUT, async move {
            let mut collected = Vec::new();
            while let Some(frame) = body.frame().await {
                let frame = frame.map_err(|error| {
                    Refusal::invalid(&format!("the request body could not be read: {error}"))
                })?;
                if let Some(data) = frame.data_ref() {
                    let needed = collected.len() + data.len();
                    if needed > limit {
                        return Err(Refusal::too_large());
                    }
                    if needed > collected.capacity() {
                        // Grow on demand without letting Vec's growth exceed the reservation.
                        let capacity = needed.max(collected.capacity() * 2).min(limit);
                        collected.reserve_exact(capacity - collected.len());
                    }
                    collected.extend_from_slice(data);
                }
            }
            Ok(Bytes::from(collected))
        })
        .await
        .map_err(|_| Refusal::invalid("the request body was not read in time"))??;
        Ok((bytes, permit))
    }
}

/// Don't drain an unread body or let the peer reuse its connection after a refusal.
pub(super) fn close(refusal: Refusal) -> Response<GatewayBody> {
    let mut response = refusal.response();
    response
        .headers_mut()
        .insert(CONNECTION, HeaderValue::from_static("close"));
    response
}
