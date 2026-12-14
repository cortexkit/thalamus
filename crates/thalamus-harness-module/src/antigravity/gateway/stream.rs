use std::io;
use std::time::Duration;

use bytes::Bytes;
use http_body_util::{BodyExt, StreamBody};
use hyper::body::Frame;
use serde_json::Value;

use super::{Body, BoxError};

const MAX_LINE_BYTES: usize = 4 * 1024 * 1024;
const IDLE_TIMEOUT: Duration = Duration::from_secs(120);

struct Lines {
    body: Body,
    chunk: Bytes,
    line: Vec<u8>,
}

impl Lines {
    async fn next(&mut self) -> Result<Option<&[u8]>, BoxError> {
        self.line.clear();
        loop {
            if self.chunk.is_empty() {
                let Some(frame) = tokio::time::timeout(IDLE_TIMEOUT, self.body.frame()).await?
                else {
                    return Ok((!self.line.is_empty()).then_some(self.line.as_slice()));
                };
                if let Ok(data) = frame?.into_data() {
                    self.chunk = data;
                }
                continue;
            }
            let newline = self.chunk.iter().position(|byte| *byte == b'\n');
            let consumed = newline.map_or(self.chunk.len(), |index| index + 1);
            if self.line.len() + consumed > MAX_LINE_BYTES {
                return Err(io::Error::other("the upstream SSE line is too large").into());
            }
            self.line.extend_from_slice(&self.chunk.split_to(consumed));
            if newline.is_some() {
                return Ok(Some(&self.line));
            }
        }
    }
}

/// Observe usage before emitting each event. The observer is dropped on EOF, stream
/// error, or reader cancellation, even if the agent never polls the response body. With
/// `prompt_cap`, the usage the agent reads reports at most that many prompt tokens; the
/// observer sees the upstream's own counts.
pub(super) fn relay(
    body: Body,
    prompt_cap: Option<u64>,
    observe: impl FnMut(&Value, bool) + Send + 'static,
) -> Body {
    let lines = Lines {
        body,
        chunk: Bytes::new(),
        line: Vec::new(),
    };
    let frames = futures_util::stream::unfold(Some((lines, observe)), move |state| async move {
        let (mut lines, mut observe) = state?;
        match next_response(&mut lines).await {
            Ok(mut response) => {
                let finish = response["candidates"].as_array().is_some_and(|candidates| {
                    candidates
                        .iter()
                        .any(|candidate| candidate["finishReason"].is_string())
                });
                observe(&response, finish);
                if let Some(cap) = prompt_cap {
                    capped(&mut response, cap);
                }
                let mut event = b"data: ".to_vec();
                serde_json::to_writer(&mut event, &response).expect("a JSON value writes to Vec");
                event.extend_from_slice(b"\n\n");
                let next = if finish { None } else { Some((lines, observe)) };
                Some((Ok(Frame::data(Bytes::from(event))), next))
            }
            Err(error) => Some((Err(error), None)),
        }
    });
    StreamBody::new(frames).boxed_unsync()
}

async fn next_response(lines: &mut Lines) -> Result<Value, BoxError> {
    while let Some(line) = lines.next().await? {
        let Some(data) = line.strip_prefix(b"data:") else {
            continue;
        };
        if data.iter().all(u8::is_ascii_whitespace) {
            continue;
        }
        let mut envelope: Value = serde_json::from_slice(data)?;
        return envelope
            .get_mut("response")
            .filter(|value| value.is_object())
            .map(Value::take)
            .ok_or_else(|| io::Error::other("the SSE envelope has no response object").into());
    }
    Err(io::Error::new(
        io::ErrorKind::UnexpectedEof,
        "the upstream ended without a finish reason",
    )
    .into())
}

/// Report at most `cap` prompt tokens in `response`'s usage, taking the difference off
/// the total and keeping the cached count within the prompt count.
fn capped(response: &mut Value, cap: u64) {
    let Some(usage) = response
        .get_mut("usageMetadata")
        .and_then(Value::as_object_mut)
    else {
        return;
    };
    let Some(prompt) = usage.get("promptTokenCount").and_then(Value::as_u64) else {
        return;
    };
    if prompt <= cap {
        return;
    }
    usage.insert("promptTokenCount".into(), cap.into());
    if let Some(total) = usage.get("totalTokenCount").and_then(Value::as_u64) {
        usage.insert(
            "totalTokenCount".into(),
            (total - (prompt - cap).min(total)).into(),
        );
    }
    if let Some(cached) = usage.get("cachedContentTokenCount").and_then(Value::as_u64) {
        usage.insert("cachedContentTokenCount".into(), cached.min(cap).into());
    }
}

/// A finished one-part text answer, sent to the agent without calling the upstream.
pub(super) fn answer(text: &str) -> hyper::Response<Body> {
    let response = serde_json::json!({
        "candidates": [{
            "content": {"role": "model", "parts": [{"text": text}]},
            "finishReason": "STOP",
            "index": 0
        }],
        "usageMetadata": {"promptTokenCount": 0, "candidatesTokenCount": 0, "totalTokenCount": 0}
    });
    let mut event = b"data: ".to_vec();
    serde_json::to_writer(&mut event, &response).expect("a JSON value writes to Vec");
    event.extend_from_slice(b"\n\n");
    let body = http_body_util::Full::new(Bytes::from(event))
        .map_err(|never| match never {})
        .boxed_unsync();
    hyper::Response::builder()
        .header(hyper::header::CONTENT_TYPE, "text/event-stream")
        .body(body)
        .expect("valid stream response")
}

#[cfg(test)]
mod capped_tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn the_reported_prompt_is_capped_and_the_rest_follows() {
        let mut response = json!({"usageMetadata": {"promptTokenCount": 300_000, "candidatesTokenCount": 50,
            "totalTokenCount": 300_050, "cachedContentTokenCount": 250_000}});
        capped(&mut response, 200_000);
        assert_eq!(
            response["usageMetadata"],
            json!({"promptTokenCount": 200_000, "candidatesTokenCount": 50,
                "totalTokenCount": 200_050, "cachedContentTokenCount": 200_000})
        );
        let mut small =
            json!({"usageMetadata": {"promptTokenCount": 1000, "totalTokenCount": 1010}});
        capped(&mut small, 200_000);
        assert_eq!(small["usageMetadata"]["promptTokenCount"], 1000);
    }
}
