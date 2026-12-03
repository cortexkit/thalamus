//! The provider's own words when it refuses a request as too long.
//!
//! Claude Code keeps only "Prompt is too long" of such a refusal (its `result` carries no
//! count), but the runner and the session's compaction provider need the size the
//! provider stated (`neutral::length_refusal`). So the gateway reads the body of every
//! HTTP 400 the provider answers, which is a small JSON error, and passes it on to Claude
//! Code byte for byte.

use crate::neutral::media_refusal::{self, MediaRefusal};
use http_body_util::{BodyExt, Full, Limited};

/// How long the gateway waits for a 400's body before it gives up on reading it.
const READ_FOR: std::time::Duration = std::time::Duration::from_secs(30);

/// The largest 400 body the gateway reads. A provider's error is a few hundred bytes.
const MOST: usize = 1024 * 1024;

/// A provider's refusal as Claude Code gets it (the same bytes), the length
/// message or a recognized media refusal. A media refusal is never both.
pub(super) async fn limit_refusal(
    response: hyper::Response<hyper::body::Incoming>,
) -> Result<
    (
        hyper::Response<super::GatewayBody>,
        Option<String>,
        Option<MediaRefusal>,
    ),
    super::Refusal,
> {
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
    let message = if media.is_none() && parts.status == hyper::StatusCode::BAD_REQUEST {
        serde_json::from_slice::<serde_json::Value>(&bytes)
            .ok()
            .and_then(|value| value["error"]["message"].as_str().map(str::to_owned))
            .filter(|message| crate::neutral::length_refusal::parse(message).is_some())
    } else {
        None
    };
    let response = hyper::Response::from_parts(
        parts,
        Full::new(bytes)
            .map_err(|never| -> super::BoxError { match never {} })
            .boxed_unsync(),
    );
    Ok((response, message, media))
}
