use std::io;
use std::time::Duration;

use bytes::Bytes;
use http_body_util::{BodyExt, StreamBody};
use hyper::body::Frame;
use serde_json::Value;

use super::{Body, BoxError};
use crate::neutral::antigravity::next_turn::{answer_in, Answer};

const MAX_LINE_BYTES: usize = 4 * 1024 * 1024;
/// How long an answer that has begun may stay silent.
const IDLE_TIMEOUT: Duration = Duration::from_secs(120);

struct Lines {
    body: Body,
    chunk: Bytes,
    line: Vec<u8>,
    /// How long the next piece may take. The head of an answer can come long before its
    /// first word.
    patience: Duration,
}

impl Lines {
    fn new(body: Body) -> Self {
        Self {
            body,
            chunk: Bytes::new(),
            line: Vec::new(),
            patience: super::upload::ANSWER,
        }
    }

    async fn next(&mut self) -> Result<Option<&[u8]>, BoxError> {
        self.line.clear();
        loop {
            if self.chunk.is_empty() {
                let Some(frame) = tokio::time::timeout(self.patience, self.body.frame()).await?
                else {
                    return Ok((!self.line.is_empty()).then_some(self.line.as_slice()));
                };
                if let Ok(data) = frame?.into_data() {
                    self.chunk = data;
                    self.patience = IDLE_TIMEOUT;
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

/// The text of one reply as it comes in. When the model goes on with a made-up message from
/// the other side ([`answer_in`]), the reply ends before it, so the agent never stores or
/// runs anything of it.
struct AnswerText {
    /// Text that could still turn out to open a made-up turn.
    held: String,
    /// Whether nothing of the reply's text was let through yet.
    from_start: bool,
    /// Whether what was let through says or calls anything. Thinking doesn't count.
    says: bool,
}

impl AnswerText {
    fn new() -> Self {
        Self {
            held: String::new(),
            from_start: true,
            says: false,
        }
    }

    /// The text that can go on after `text` came, and whether the answer ends with it. With
    /// `last`, no text follows, so none is held.
    fn take(&mut self, text: &str, last: bool) -> (String, bool) {
        self.held.push_str(text);
        let (end, over) = match answer_in(&self.held, self.from_start) {
            Answer::To(end) => (end, true),
            Answer::MaybeTo(end) if !last => (end, false),
            Answer::Whole | Answer::MaybeTo(_) => (self.held.len(), false),
        };
        let rest = self.held.split_off(end);
        let answer = std::mem::replace(&mut self.held, rest);
        self.from_start &= answer.is_empty();
        (answer, over)
    }

    /// Let through what `response` holds of the answer. Answers whether anything is left of
    /// it to send, and whether the answer was cut there.
    fn pass(&mut self, response: &mut Value, finish: bool) -> (bool, bool) {
        let Some(candidate) = response.pointer_mut("/candidates/0") else {
            return (true, false);
        };
        let parts = candidate.pointer_mut("/content/parts");
        let before = match parts.and_then(Value::as_array_mut) {
            Some(parts) => std::mem::take(parts),
            None if finish && !self.held.is_empty() => {
                candidate["content"] = serde_json::json!({"role": "model", "parts": []});
                Vec::new()
            }
            None => return (true, false),
        };
        let had = before.len();
        let last_text = before.iter().rposition(is_answer_text);
        let mut parts = Vec::with_capacity(had + 1);
        let mut cut = false;
        for (at, mut part) in before.into_iter().enumerate() {
            if is_answer_text(&part) {
                let text = part["text"].as_str().unwrap_or_default();
                let (answer, over) = self.take(text, finish && Some(at) == last_text);
                cut = over;
                // A part can be there only for its signature.
                let kept = !answer.is_empty() || (!cut && part["thoughtSignature"].is_string());
                part["text"] = answer.into();
                if cut {
                    if let Some(part) = part.as_object_mut() {
                        part.remove("thoughtSignature");
                    }
                }
                if kept {
                    parts.push(part);
                }
                if cut {
                    break;
                }
            } else {
                // A call or a thought after text: the text was the answer.
                if !self.held.is_empty() {
                    parts.push(serde_json::json!({"text": self.take("", true).0}));
                }
                parts.push(part);
            }
        }
        if finish && !cut && !self.held.is_empty() {
            parts.push(serde_json::json!({"text": self.take("", true).0}));
        }
        if cut {
            if parts.is_empty() {
                parts.push(serde_json::json!({"text": ""}));
            }
            candidate["finishReason"] = "STOP".into();
        }
        self.says |= parts.iter().any(|part| {
            let text = part["text"].as_str().filter(|_| part["thought"] != true);
            part["functionCall"].is_object() || text.is_some_and(|text| !text.trim().is_empty())
        });
        let sends = finish || cut || had == 0 || !parts.is_empty();
        candidate["content"]["parts"] = parts.into();
        (sends, cut)
    }
}

/// How many prompt tokens the agent is told an answer's request used.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(super) enum Told {
    AsCounted,
    AtMost(u64),
    AtLeast(u64),
}

/// Whether `part` is text of the answer, not a thought.
fn is_answer_text(part: &Value) -> bool {
    part["text"].is_string() && part["thought"] != true
}

/// Observe usage before emitting each event. The observer is dropped on EOF, stream
/// error, or reader cancellation, even if the agent never polls the response body. The agent
/// reads the prompt tokens of `told`; the observer sees the upstream's own counts. A reply ends where the model makes up the next
/// message ([`AnswerText`]). `on_early_end` is told of that, and of a reply that broke off.
///
/// The agent throws away a reply that Google ended at its output limit, and asks again. With
/// `keeps_cut`, a reply that says something reaches it as one that ended normally, so it keeps
/// the words and runs a call that came whole. The observer sees Google's own reason. A reply
/// cut before its first word is the agent's to deal with.
pub(super) fn relay(
    body: Body,
    told: Told,
    keeps_cut: bool,
    observe: impl FnMut(&Value, bool) + Send + 'static,
    on_early_end: impl Fn(EarlyEnd) + Send + 'static,
) -> Body {
    let lines = Lines::new(body);
    let state = Some((lines, observe, on_early_end, AnswerText::new()));
    let frames = futures_util::stream::unfold(state, move |state| async move {
        let (mut lines, mut observe, on_early_end, mut text) = state?;
        loop {
            let mut response = match next_response(&mut lines).await {
                Ok(response) => response,
                Err(error) => {
                    on_early_end(EarlyEnd::BrokeOff(&error));
                    return Some((Err(error), None));
                }
            };
            super::tools::native_names(&mut response);
            let finish = finishes(&response);
            let (sends, cut) = text.pass(&mut response, finish);
            observe(&response, finish || cut);
            if cut {
                on_early_end(EarlyEnd::MadeUpMessage);
            }
            if !sends {
                continue;
            }
            if keeps_cut && text.says {
                end_normally(&mut response);
            }
            tell(&mut response, told, finish || cut);
            let mut event = b"data: ".to_vec();
            serde_json::to_writer(&mut event, &response).expect("a JSON value writes to Vec");
            event.extend_from_slice(b"\n\n");
            let next = (!finish && !cut).then_some((lines, observe, on_early_end, text));
            return Some((Ok(Frame::data(Bytes::from(event))), next));
        }
    });
    StreamBody::new(frames).boxed_unsync()
}

/// Why a reply reaches the agent only in part.
pub(super) enum EarlyEnd<'a> {
    /// The model went on with a made-up message from the other side.
    MadeUpMessage,
    /// The connection or Google's own words ended it. The agent throws away what came, and asks
    /// again.
    BrokeOff(&'a BoxError),
}

fn finishes(response: &Value) -> bool {
    response["candidates"].as_array().is_some_and(|candidates| {
        candidates
            .iter()
            .any(|candidate| candidate["finishReason"].is_string())
    })
}

/// Name the output limit as no reason for the end of the reply.
fn end_normally(response: &mut Value) {
    if let Some(reason) = response.pointer_mut("/candidates/0/finishReason") {
        if reason == "MAX_TOKENS" {
            *reason = "STOP".into();
        }
    }
}

/// Read a reply to its end here instead of relaying it, showing `observe` each event.
pub(super) async fn read(body: Body, mut observe: impl FnMut(&Value)) -> Result<(), BoxError> {
    let mut lines = Lines::new(body);
    loop {
        let response = next_response(&mut lines).await?;
        observe(&response);
        if finishes(&response) {
            return Ok(());
        }
    }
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
        if let Some(response) = envelope.get_mut("response").filter(|v| v.is_object()) {
            return Ok(response.take());
        }
        // Google can also say in the middle of a reply that it can't go on.
        let error = &envelope["error"];
        return Err(io::Error::other(format!(
            "the SSE envelope has no response object; its error is {} {}",
            error["code"], error["status"]
        ))
        .into());
    }
    Err(io::Error::new(
        io::ErrorKind::UnexpectedEof,
        "the upstream ended without a finish reason",
    )
    .into())
}

/// Put the prompt tokens of `told` into the usage `response` reports, with the total moved by
/// as much and the cached count no larger than the prompt count. The `last` event of an answer
/// that never reported any gets them if the agent has to hear of a full context.
fn tell(response: &mut Value, told: Told, last: bool) {
    let counted = response["usageMetadata"]["promptTokenCount"].as_u64();
    let prompt = match (told, counted) {
        (Told::AtMost(cap), Some(count)) if count > cap => cap,
        (Told::AtLeast(floor), Some(count)) if count < floor => floor,
        (Told::AtLeast(floor), None) if last => floor,
        _ => return,
    };
    let count = counted.unwrap_or(0);
    let usage = &mut response["usageMetadata"];
    usage["promptTokenCount"] = prompt.into();
    let total = usage["totalTokenCount"].as_u64();
    if total.is_some() || counted.is_none() {
        let rest = total.unwrap_or(0).saturating_sub(count);
        usage["totalTokenCount"] = prompt.saturating_add(rest).into();
    }
    if let Some(cached) = usage["cachedContentTokenCount"].as_u64() {
        usage["cachedContentTokenCount"] = cached.min(prompt).into();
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
mod answer_tests {
    use super::*;
    use serde_json::json;
    use std::sync::{Arc, Mutex};

    /// What the agent reads of a reply that Google sent as `events`: its parts with the text
    /// of neighbouring ones joined, its finish reason, and how often a cut was told.
    async fn read(events: &[Value]) -> (Vec<Value>, Value, usize) {
        let upstream: String = events
            .iter()
            .map(|event| format!("data: {}\n\n", json!({ "response": event })))
            .collect();
        let body = http_body_util::Full::new(Bytes::from(upstream))
            .map_err(|never| match never {})
            .boxed_unsync();
        let cuts = Arc::new(Mutex::new(0));
        let told = cuts.clone();
        let finished = Arc::new(Mutex::new(false));
        let done = finished.clone();
        let body = relay(
            body,
            Told::AsCounted,
            true,
            move |_, finish| *done.lock().unwrap() |= finish,
            move |_| *told.lock().unwrap() += 1,
        );
        let read = body.collect().await.unwrap().to_bytes();
        let (mut parts, mut reason) = (Vec::<Value>::new(), Value::Null);
        for line in std::str::from_utf8(&read).unwrap().split("\n\n") {
            let Some(event) = line.strip_prefix("data: ") else {
                continue;
            };
            let event: Value = serde_json::from_str(event).unwrap();
            let candidate = &event["candidates"][0];
            let sent = candidate["content"]["parts"].as_array();
            for part in sent.into_iter().flatten() {
                match parts.last_mut() {
                    Some(last) if is_answer_text(last) && is_answer_text(part) => {
                        let text = [last, part].map(|p| p["text"].as_str().unwrap().to_owned());
                        last["text"] = text.concat().into();
                    }
                    _ => parts.push(part.clone()),
                }
            }
            if candidate["finishReason"].is_string() {
                reason = candidate["finishReason"].clone();
            }
        }
        assert!(*finished.lock().unwrap(), "the observer saw no end");
        let cuts = *cuts.lock().unwrap();
        (parts, reason, cuts)
    }

    fn event(parts: Value, reason: Option<&str>) -> Value {
        let mut event = json!({"candidates": [{"content": {"role": "model", "parts": parts}}]});
        if let Some(reason) = reason {
            event["candidates"][0]["finishReason"] = reason.into();
        }
        event
    }

    #[tokio::test]
    async fn a_reply_ends_where_the_model_makes_up_the_next_message() {
        let whole = "§45833§ sent\nuser\n§45834§ <USER_REQUEST>\nInbox: 1 notice\n";
        let ends: Vec<usize> = (1..whole.len())
            .filter(|at| whole.is_char_boundary(*at))
            .collect();
        for at in ends {
            let (one, two) = whole.split_at(at);
            let (parts, reason, cuts) = read(&[
                event(
                    json!([{"thought": true, "text": "user\n<USER_REQUEST>"}]),
                    None,
                ),
                event(json!([{ "text": one }]), None),
                event(json!([{ "text": two }]), None),
                event(
                    json!([{"functionCall": {"id": "a", "name": "bash", "args": {}}}]),
                    None,
                ),
                event(
                    json!([{"text": "", "thoughtSignature": "s"}]),
                    Some("MAX_TOKENS"),
                ),
            ])
            .await;
            assert_eq!(
                parts[1..],
                [json!({"text": "§45833§ sent"})],
                "split at {at}: a call the model made for a message nobody sent went on"
            );
            assert_eq!((reason, cuts), (json!("STOP"), 1), "split at {at}");
        }
        // The same when the message and the call for it come in one event.
        let together = json!([
            {"text": whole},
            {"functionCall": {"id": "a", "name": "bash", "args": {}}},
        ]);
        let (parts, reason, cuts) = read(&[event(together, Some("STOP"))]).await;
        assert_eq!(parts, [json!({"text": "§45833§ sent"})]);
        assert_eq!((reason, cuts), (json!("STOP"), 1));
    }

    /// The agent throws away a reply that ends for Google's output limit. One that says or
    /// calls something reaches it as ended, in whichever event its words came; one of
    /// thinking alone, and one that ended for another reason, as Google sent it.
    #[tokio::test]
    async fn a_reply_cut_at_the_output_limit_ends_normally_once_it_says_something() {
        let text = |text: &str| json!([{ "text": text }]);
        let call = json!([{"functionCall": {"name": "bash", "args": {}}}]);
        let thought = json!([{"thought": true, "text": "Hm."}]);
        let end = |reason: &str| json!({"candidates": [{"finishReason": reason}]});
        for (events, reason) in [
            (vec![event(text("Half"), None), end("MAX_TOKENS")], "STOP"),
            (vec![event(text("Half"), Some("MAX_TOKENS"))], "STOP"),
            // Held back until the end, since it could have opened a made-up message.
            (vec![event(text("user"), None), end("MAX_TOKENS")], "STOP"),
            (vec![event(call, None), end("MAX_TOKENS")], "STOP"),
            (
                vec![event(thought.clone(), None), end("MAX_TOKENS")],
                "MAX_TOKENS",
            ),
            (
                vec![event(text("\n"), None), end("MAX_TOKENS")],
                "MAX_TOKENS",
            ),
            (vec![end("MAX_TOKENS")], "MAX_TOKENS"),
            (vec![event(text("Half"), None), end("SAFETY")], "SAFETY"),
        ] {
            let (_, read, cuts) = read(&events).await;
            assert_eq!((read, cuts), (json!(reason), 0), "{events:?}");
        }
    }

    #[tokio::test]
    async fn the_observer_sees_google_s_own_reason_for_a_cut_reply() {
        let sent = event(json!([{"text": "Half"}]), Some("MAX_TOKENS"));
        let body = http_body_util::Full::new(Bytes::from(format!(
            "data: {}\n\n",
            json!({ "response": sent })
        )))
        .map_err(|never| match never {})
        .boxed_unsync();
        let seen = Arc::new(Mutex::new(Vec::new()));
        let told = seen.clone();
        let observe = move |event: &Value, _| told.lock().unwrap().push(event.clone());
        let relayed = relay(body, Told::AsCounted, true, observe, |_| ());
        relayed.collect().await.unwrap();
        assert_eq!(*seen.lock().unwrap(), [sent]);
    }

    #[tokio::test]
    async fn a_reply_that_breaks_off_fails_and_says_why() {
        let begun = json!({"response": event(json!([{"thought": true, "text": "Hm."}]), None)});
        let refused = json!({"error": {"code": 503, "status": "UNAVAILABLE", "message": "m"}});
        for (then, why) in [
            (String::new(), "the upstream ended without a finish reason"),
            (
                format!("data: {refused}\n\n"),
                "the SSE envelope has no response object; its error is 503 \"UNAVAILABLE\"",
            ),
        ] {
            let sent = format!("data: {begun}\n\n{then}");
            let body = http_body_util::Full::new(Bytes::from(sent))
                .map_err(|never| match never {})
                .boxed_unsync();
            let told = Arc::new(Mutex::new(Vec::new()));
            let ends = told.clone();
            let relayed = relay(
                body,
                Told::AsCounted,
                true,
                |_, _| (),
                move |end| {
                    let EarlyEnd::BrokeOff(error) = end else {
                        panic!("nothing was made up");
                    };
                    ends.lock().unwrap().push(error.to_string());
                },
            );
            assert!(relayed.collect().await.is_err());
            assert_eq!(*told.lock().unwrap(), [why]);
        }
    }

    #[test]
    fn an_event_without_text_goes_on_as_it_came() {
        for event in [
            json!({"usageMetadata": {"promptTokenCount": 1}}),
            json!({"candidates": []}),
            json!({"candidates": [{}]}),
            json!({"candidates": [{"content": {"role": "model"}, "finishReason": "STOP"}]}),
        ] {
            for finish in [false, true] {
                let mut passed = event.clone();
                assert_eq!(AnswerText::new().pass(&mut passed, finish), (true, false));
                assert_eq!(passed, event);
            }
        }
    }

    #[tokio::test]
    async fn an_answer_goes_on_whole_with_its_calls_and_signature() {
        let call = json!({"functionCall": {"id": "a", "name": "bash", "args": {}}});
        let (parts, reason, cuts) = read(&[
            event(json!([{"text": "For the\n"}]), None),
            event(json!([{"text": "user"}]), None),
            event(json!([call]), None),
            event(json!([{"text": "Done.\nuser\n"}]), None),
            event(json!([{"text": "", "thoughtSignature": "s"}]), Some("STOP")),
        ])
        .await;
        assert_eq!(parts[0], json!({"text": "For the\nuser"}));
        assert_eq!(parts[1], call);
        assert_eq!(parts[2]["text"], "Done.\nuser\n");
        assert_eq!((reason, cuts), (json!("STOP"), 0));
        // Text held to the end goes out also when the last event has no part.
        let end = json!({"candidates": [{"finishReason": "STOP"}]});
        let (parts, _, _) = read(&[event(json!([{"text": "sent\n"}]), None), end]).await;
        assert_eq!(parts, [json!({"text": "sent\n"})]);
    }
}

#[cfg(test)]
mod told_tests {
    use super::*;
    use serde_json::json;

    fn told(mut response: Value, told: Told, last: bool) -> Value {
        tell(&mut response, told, last);
        response["usageMetadata"].take()
    }

    #[test]
    fn the_reported_prompt_is_capped_and_the_rest_follows() {
        let response = json!({"usageMetadata": {"promptTokenCount": 300_000, "candidatesTokenCount": 50,
            "totalTokenCount": 300_050, "cachedContentTokenCount": 250_000}});
        assert_eq!(
            told(response.clone(), Told::AtMost(200_000), true),
            json!({"promptTokenCount": 200_000, "candidatesTokenCount": 50,
                "totalTokenCount": 200_050, "cachedContentTokenCount": 200_000})
        );
        for as_counted in [
            Told::AsCounted,
            Told::AtLeast(300_000),
            Told::AtMost(300_000),
        ] {
            let usage = told(response.clone(), as_counted, true);
            assert_eq!(usage, response["usageMetadata"], "{as_counted:?}");
        }
    }

    #[test]
    fn a_full_context_is_reported_whatever_google_counted() {
        let full = Told::AtLeast(300_000);
        let small = json!({"usageMetadata": {"promptTokenCount": 1000, "totalTokenCount": 1010,
            "cachedContentTokenCount": 900}});
        assert_eq!(
            told(small, full, false),
            json!({"promptTokenCount": 300_000, "totalTokenCount": 300_010,
                "cachedContentTokenCount": 900})
        );
        assert_eq!(
            told(json!({}), full, true),
            json!({"promptTokenCount": 300_000, "totalTokenCount": 300_000})
        );
        assert_eq!(told(json!({}), full, false), Value::Null);
    }
}
