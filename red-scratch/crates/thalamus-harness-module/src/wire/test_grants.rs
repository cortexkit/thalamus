//! Feature-gated read-grant handoff from the module to conformance tests, absent
//! from the published runner surface.

use super::*;
use serde_json::{json, Value};

pub(super) const METHOD: &str = "harness.test_read_grant";

pub(super) fn is_request(bytes: &[u8]) -> bool {
    serde_json::from_slice::<Value>(bytes)
        .ok()
        .is_some_and(|body| body["method"] == METHOD)
}

pub(super) async fn answer(
    mut serving: tokio::sync::watch::Receiver<Serving>,
    frame: &Frame,
    bound: bool,
) -> Result<Frame, Error> {
    if !bound {
        return error(
            frame,
            "invalid_request",
            "the private read oracle requires a bound test connection",
        );
    }
    let body: Value = serde_json::from_slice(&frame.body)?;
    if body["params"]["host_id"] != "opencode2"
        || body["params"]
            .as_object()
            .is_none_or(|params| params.len() != 1)
    {
        return error(
            frame,
            "invalid_params",
            "the private read oracle requires host_id opencode2",
        );
    }
    let host = {
        let now = serving
            .wait_for(|now| !matches!(now, Serving::Starting))
            .await
            .map_err(|_| "the test module is stopping")?;
        match &*now {
            Serving::Ready { opencode2, .. } => opencode2.clone(),
            _ => None,
        }
    };
    let Some(host) = host else {
        return error(
            frame,
            "transient",
            "the private read oracle has no OpenCode host",
        );
    };
    match host.read_grant_for_test().await {
        Ok(grant) => reply(frame, FrameType::Response, json!({"result":grant})),
        Err(_) => error(
            frame,
            "transient",
            "the held host's private read grant is unavailable",
        ),
    }
}
