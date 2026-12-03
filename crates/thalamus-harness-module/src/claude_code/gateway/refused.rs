//! The provider's own words when it refuses a request as too long.
//!
//! Claude Code keeps only "Prompt is too long" of such a refusal (its `result` carries no
//! count), but the runner and the session's compaction provider need the size the
//! provider stated (`neutral::length_refusal`). So the gateway reads the body of every
//! HTTP 400 the provider answers, which is a small JSON error, and passes it on to Claude
//! Code byte for byte.

use crate::neutral::media_refusal::{self, MediaRefusal};
use bytes::Bytes;
use http_body_util::{BodyExt, Full, Limited};
use hyper::{HeaderMap, Response, StatusCode};
use std::sync::{Arc, Mutex};

/// A session's replay slot belongs to exactly one live run. An in-flight request
/// holds its own reference so an answer that arrives after the run has changed
/// can't put a refusal into the next run's slot.
#[derive(Debug, Default)]
pub(crate) struct RunRefusals(Option<(String, AdmittedRun)>);

impl RunRefusals {
    pub(crate) fn for_run(&mut self, id: Option<String>) -> Option<AdmittedRun> {
        match id {
            None => self.clear(),
            Some(id) if self.0.as_ref().is_none_or(|(current, _)| *current != id) => {
                self.0 = Some((id.clone(), AdmittedRun::named(id)));
            }
            Some(_) => {}
        }
        self.0.as_ref().map(|(_, run)| run.clone())
    }

    pub(crate) fn clear(&mut self) {
        self.0 = None;
    }

    pub(crate) fn is_for(&self, run_id: &str) -> bool {
        self.0
            .as_ref()
            .is_some_and(|(current, _)| current == run_id)
    }
}

/// A replay slot shared by requests admitted to the same live run.
#[derive(Clone, Debug, Default)]
pub struct AdmittedRun(Arc<Mutex<Option<Provider400>>>, Option<Arc<str>>);

impl AdmittedRun {
    pub(crate) fn named(run_id: String) -> Self {
        Self(Arc::default(), Some(run_id.into()))
    }

    pub(super) fn media_request_run_id(&self) -> Option<&str> {
        self.1.as_deref()
    }

    pub(super) fn same_as(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }

    pub(super) fn replay(&self) -> Option<Response<super::GatewayBody>> {
        let held = self.0.lock().unwrap_or_else(|p| p.into_inner());
        let refusal = held.as_ref()?;
        let mut response = Response::new(full(refusal.body.clone()));
        *response.status_mut() = StatusCode::BAD_REQUEST;
        *response.headers_mut() = refusal.headers.clone();
        Some(response)
    }

    pub(super) fn answered(&self, status: StatusCode, refusal: Option<Provider400>) {
        if status.is_success() || refusal.is_some() {
            let mut held = self.0.lock().unwrap_or_else(|p| p.into_inner());
            if status.is_success() {
                *held = None;
            } else if held.is_none() {
                *held = refusal;
            }
        }
    }
}

#[derive(Debug)]
pub(super) struct Provider400 {
    headers: HeaderMap,
    body: Bytes,
}

/// How long the gateway waits for a 400's body before it gives up on reading it.
const READ_FOR: std::time::Duration = std::time::Duration::from_secs(30);

/// The largest 400 body the gateway reads. A provider's error is a few hundred bytes.
const MOST: usize = 1024 * 1024;

pub(super) struct LimitRefusal {
    pub response: Response<super::GatewayBody>,
    pub length: Option<String>,
    pub media: Option<MediaRefusal>,
    pub replay: Option<Provider400>,
}

/// A provider's refusal as Claude Code gets it (the same bytes), the length
/// message or a recognized media refusal. A recognized 400 can also be replayed.
pub(super) async fn limit_refusal(
    response: hyper::Response<hyper::body::Incoming>,
) -> Result<LimitRefusal, super::Refusal> {
    let (parts, body) = response.into_parts();
    let bytes = tokio::time::timeout(READ_FOR, Limited::new(body, MOST).collect())
        .await
        .map_err(|_| super::Refusal::upstream("the provider's refusal was not read in time"))?
        .map_err(|_| super::Refusal::upstream("the provider's refusal could not be read"))?
        .to_bytes();
    let media = if crate::runner::media_limits::ENABLED {
        media_refusal::parse(parts.status.as_u16(), &bytes)
    } else {
        None
    };
    let length = if media.is_none() && parts.status == StatusCode::BAD_REQUEST {
        serde_json::from_slice::<serde_json::Value>(&bytes)
            .ok()
            .and_then(|value| value["error"]["message"].as_str().map(str::to_owned))
            .filter(|message| crate::neutral::length_refusal::parse(message).is_some())
    } else {
        None
    };
    let replay = (parts.status == StatusCode::BAD_REQUEST && (length.is_some() || media.is_some()))
        .then(|| Provider400 {
            headers: super::forward::response_headers(&parts.headers),
            body: bytes.clone(),
        });
    Ok(LimitRefusal {
        response: Response::from_parts(parts, full(bytes)),
        length,
        media,
        replay,
    })
}

fn full(bytes: Bytes) -> super::GatewayBody {
    Full::new(bytes)
        .map_err(|never| -> super::BoxError { match never {} })
        .boxed_unsync()
}
