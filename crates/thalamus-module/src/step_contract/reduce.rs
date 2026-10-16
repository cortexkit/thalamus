//! Deliver ctx_reduce as a Magic Context tool call on the same daemon route as the
//! conversation's setup, hooks and step. Magic Context keys a step-contract
//! conversation, and the tags it assigned to that conversation's messages, by the
//! route the plan was admitted on; a call on any other binding finds no such
//! conversation and can't resolve the tag numbers.

use super::{StepClient, StepTransport};
use crate::reduce_client::{retry_delay, retryable, ATTEMPT_TIMEOUT, MAX_ATTEMPTS};
use serde::Deserialize;
use std::sync::Arc;
use subc_client_rs::CallOptions;
use subc_protocol::{BindIdentity, RouteTarget};
use thalamus_core::{ReduceCall, ReduceStats};

#[derive(Debug, Default)]
pub(crate) struct ReduceReply {
    pub acknowledged: u64,
    pub duplicate: bool,
    pub unknown: u64,
    pub after_retry: bool,
}

impl StepClient {
    /// Copy the admitted route so reduction retries never retain the mutex needed
    /// by this conversation's hooks and next step.
    pub(crate) fn reduce_route(&self) -> ReduceRoute {
        ReduceRoute {
            transport: Arc::clone(&self.transport),
            target: self.target.clone(),
            bind: Clone::clone(&self.bind),
            key: serde_json::to_vec(&(&self.target, &self.bind))
                .expect("route identity is serializable"),
        }
    }
}

pub(crate) struct ReduceRoute {
    transport: Arc<dyn StepTransport>,
    target: RouteTarget,
    bind: BindIdentity,
    pub key: Vec<u8>,
}

impl ReduceRoute {
    pub(crate) async fn reduce(
        &self,
        call: &ReduceCall,
        stats: &ReduceStats,
    ) -> Result<ReduceReply, String> {
        let body = serde_json::to_vec(&serde_json::json!({
            "name": "ctx_reduce", "arguments": { "drop": call.drop_ranges_raw }
        }))
        .map_err(|error| format!("step_reduce_encode: {error}"))?;
        for attempt in 0..MAX_ATTEMPTS {
            let result = tokio::time::timeout(
                ATTEMPT_TIMEOUT,
                self.transport.call(
                    self.target.clone(),
                    self.bind.clone(),
                    body.clone(),
                    CallOptions {
                        timeout: ATTEMPT_TIMEOUT,
                        ..CallOptions::default()
                    },
                ),
            )
            .await;
            match result {
                Ok(Ok(wire)) => {
                    stats.record_step_answered();
                    let mut reply = parse_reply(&wire)?;
                    reply.after_retry = attempt > 0;
                    return Ok(reply);
                }
                Ok(Err(error)) if attempt + 1 < MAX_ATTEMPTS && retryable(&error) => {}
                Err(_) if attempt + 1 < MAX_ATTEMPTS => {}
                Ok(Err(error)) => return Err(format!("step_reduce_transport: {error}")),
                Err(_) => return Err("step_reduce_timeout".into()),
            }
            // Magic Context deduplicates pending tag numbers, including engine-queued tags.
            // A lost reply can therefore be retried safely on this same route.
            tokio::time::sleep(retry_delay(attempt)).await;
        }
        unreachable!("bounded retry loop returns on its final attempt")
    }
}

#[derive(Deserialize)]
struct FacadeReply {
    content: Vec<Text>,
    #[serde(rename = "isError")]
    is_error: bool,
}

#[derive(Deserialize)]
struct Text {
    #[serde(rename = "type")]
    kind: String,
    text: String,
}

fn parse_reply(wire: &[u8]) -> Result<ReduceReply, String> {
    let invalid = || "step_reduce_invalid_reply".to_string();
    let reply: FacadeReply = serde_json::from_slice(wire).map_err(|_| invalid())?;
    let [text] = reply.content.as_slice() else {
        return Err(invalid());
    };
    if text.kind != "text" {
        return Err(invalid());
    }
    let mut rest = text.text.as_str();
    let mut queued = 0;
    if let Some(tail) = rest.strip_prefix("Refused: no valid tags to queue. ") {
        rest = tail;
    } else if let Some((count, tail)) = rest.split_once(" tag") {
        queued = count.parse().map_err(|_| invalid())?;
        rest = tail
            .strip_prefix("s stamped.")
            .or_else(|| tail.strip_prefix(" stamped."))
            .ok_or_else(invalid)?
            .trim();
    }
    let unknown = if rest.is_empty() {
        0
    } else {
        let numbers = rest
            .strip_prefix("tags ")
            .and_then(|s| {
                s.strip_suffix(" not found.")
                    .or_else(|| s.strip_suffix(" not found"))
            })
            .ok_or_else(invalid)?;
        let numbers = numbers
            .split(", ")
            .map(str::parse::<u64>)
            .collect::<Result<Vec<_>, _>>()
            .map_err(|_| invalid())?;
        numbers.len() as u64
    };
    if (reply.is_error && (queued != 0 || unknown == 0)) || (!reply.is_error && queued == 0) {
        return Err(format!("step_reduce_refused: {}", text.text));
    }
    Ok(ReduceReply {
        acknowledged: queued,
        unknown,
        ..ReduceReply::default()
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn facade_reply_counts_tags_and_keeps_unknown_only_distinct_from_failure() {
        let reply = |text, is_error| {
            serde_json::to_vec(&serde_json::json!({
                "content":[{"type":"text","text":text}],"isError":is_error,
            }))
            .unwrap()
        };
        let mixed = parse_reply(&reply("3 tags stamped. tags 99, 100 not found.", false)).unwrap();
        assert_eq!((mixed.acknowledged, mixed.unknown), (3, 2));
        assert_eq!(
            parse_reply(&reply("1 tag stamped.", false))
                .unwrap()
                .acknowledged,
            1
        );
        let unknown = parse_reply(&reply(
            "Refused: no valid tags to queue. tags 99 not found",
            true,
        ))
        .unwrap();
        assert_eq!((unknown.acknowledged, unknown.unknown), (0, 1));
        for (text, is_error) in [
            ("Error: Invalid range syntax.", true),
            ("", false),
            ("7 tags stamped.", true),
            ("unrecognized response", false),
        ] {
            assert!(parse_reply(&reply(text, is_error)).is_err(), "{text}");
        }
    }
}
