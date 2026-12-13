use std::io;
use std::time::Duration;

use bytes::Bytes;
use http_body_util::{BodyExt, StreamBody};
use hyper::body::{Frame, Incoming};
use serde_json::Value;

use super::{Body, BoxError};

const MAX_LINE_BYTES: usize = 4 * 1024 * 1024;
const IDLE_TIMEOUT: Duration = Duration::from_secs(120);

struct Lines {
    body: Incoming,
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
/// error, or reader cancellation, even if the agent never polls the response body.
pub(super) fn relay(body: Incoming, observe: impl FnMut(&Value, bool) + Send + 'static) -> Body {
    let lines = Lines {
        body,
        chunk: Bytes::new(),
        line: Vec::new(),
    };
    let frames = futures_util::stream::unfold(Some((lines, observe)), |state| async move {
        let (mut lines, mut observe) = state?;
        match next_response(&mut lines).await {
            Ok(response) => {
                let finish = response["candidates"].as_array().is_some_and(|candidates| {
                    candidates
                        .iter()
                        .any(|candidate| candidate["finishReason"].is_string())
                });
                let mut event = b"data: ".to_vec();
                serde_json::to_writer(&mut event, &response).expect("a JSON value writes to Vec");
                event.extend_from_slice(b"\n\n");
                observe(&response, finish);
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
