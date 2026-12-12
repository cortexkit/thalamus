//! This classifier sees the provider's response, after forwarding. It does not
//! handle pre-forward request checks. Host observation decides when to end a
//! run on a recognized provider refusal; a compaction ride is separate.

use cortexkit_role_compaction::media::{MediaLimit, MediaOver};
use cortexkit_role_llm_runner::{errors::provider_codes, run::RunError};
use serde_json::{json, Value};

/// Shapes recorded by the live probes in `test-vectors/provider-media-refusals-v2`.
/// OpenAI Responses' error inside an HTTP 200 SSE stream does not reach this
/// classifier. Gemini's generic 500 carries no typed evidence of a media limit.
const RECORDED: &[(u16, Shape)] = &[
    (400, Shape::AnthropicCount),
    (413, Shape::AnthropicRequestBytes),
    (400, Shape::OpenAiChatCount),
];

enum Shape {
    AnthropicCount,
    AnthropicRequestBytes,
    OpenAiChatCount,
}

#[derive(Clone, Debug)]
pub struct MediaRefusal {
    pub status: u16,
    pub message: String,
    pub over: MediaOver,
}

impl MediaRefusal {
    pub fn classify(&self, error: &mut RunError) {
        error.class = "permanent".into();
        error.message = self.message.clone();
        error.provider_code = provider_codes::MEDIA_LIMIT_EXCEEDED.into();
        error.status = Some(self.status);
    }
}

/// A classified failure's detail belongs to the wire error, not the host's
/// typed error envelope. All recognized 400s are count limits, and the sole
/// recognized 413 is the request byte limit. Other 400s and 413s never reach
/// this branch: the provider code is set only by classification above.
pub(crate) fn run_error_wire(error: RunError) -> Value {
    let detail = if error.provider_code == provider_codes::MEDIA_LIMIT_EXCEEDED {
        match error.status {
            Some(400) => Some(MediaLimit::Count),
            Some(413) => Some(MediaLimit::RequestBytes),
            _ => None,
        }
    } else {
        None
    };
    let mut wire = serde_json::to_value(error).expect("run error is JSON");
    if let Some(limit) = detail {
        wire["detail"] = json!({"limit": limit});
    }
    wire
}

pub fn observes_status(status: u16) -> bool {
    RECORDED.iter().any(|(recorded, _)| *recorded == status)
}

pub fn parse(status: u16, body: &[u8]) -> Option<MediaRefusal> {
    if !observes_status(status) {
        return None;
    }
    let body: Value = serde_json::from_slice(body).ok()?;
    let error = &body["error"];
    let message = error["message"].as_str()?;
    let (over, message) = RECORDED
        .iter()
        .filter(|(recorded, _)| *recorded == status)
        .find_map(|(_, shape)| match shape {
            Shape::AnthropicCount
                if body["type"] == "error" && error["type"] == "invalid_request_error" =>
            {
                let (images, documents, limit) = anthropic_counts(message)?;
                Some((
                    MediaOver::new(MediaLimit::Count, Some(limit), Some(images + documents)),
                    format!("too many images and documents: {images} + {documents} > {limit}"),
                ))
            }
            Shape::AnthropicRequestBytes if error["type"] == "request_too_large" => Some((
                MediaOver::new(MediaLimit::RequestBytes, None, None),
                "the model provider refused the request because it was too large".to_owned(),
            )),
            Shape::OpenAiChatCount if error["code"] == "max_images_per_request" => Some((
                MediaOver::new(MediaLimit::Count, None, None),
                "the model provider refused the request because it contained too many images"
                    .to_owned(),
            )),
            _ => None,
        })?;
    Some(MediaRefusal {
        status,
        message,
        over,
    })
}

fn anthropic_count(message: &str) -> Option<(u64, u64)> {
    let (images, documents, limit) = anthropic_counts(message)?;
    Some((images + documents, limit))
}

fn anthropic_counts(message: &str) -> Option<(u64, u64, u64)> {
    let (images, tail) = message
        .strip_prefix("too many images and documents: ")?
        .split_once(" + ")?;
    let (documents, limit) = tail.split_once(" > ")?;
    let count = |digits: &str| {
        digits
            .bytes()
            .all(|byte| byte.is_ascii_digit())
            .then(|| digits.parse::<u64>().ok())
            .flatten()
    };
    let images = count(images)?;
    let documents = count(documents)?;
    let actual = images.checked_add(documents)?;
    let limit = count(limit)?;
    (actual > limit && actual <= 9_007_199_254_740_991).then_some((images, documents, limit))
}

pub(crate) fn of_run(error: &Value) -> Option<MediaOver> {
    if error["provider_code"] != provider_codes::MEDIA_LIMIT_EXCEEDED {
        return None;
    }
    let error: RunError = serde_json::from_value(error.clone()).ok()?;
    let limit = error.media_limit_detail()?.limit;
    let (actual, value) = if limit == MediaLimit::Count {
        anthropic_count(&error.message)
            .map_or((None, None), |(actual, value)| (Some(actual), Some(value)))
    } else {
        (None, None)
    };
    Some(MediaOver::new(limit, value, actual))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn typed_provider_media_refusals_do_not_expose_provider_text() {
        let marker = "PRIVATE-ATTACHMENT-URL-FROM-PROVIDER";
        for (status, error, expected) in [
            (
                400,
                json!({"code":"max_images_per_request","message":marker}),
                MediaLimit::Count,
            ),
            (
                413,
                json!({"type":"request_too_large","message":marker}),
                MediaLimit::RequestBytes,
            ),
        ] {
            let body = json!({"error":error});
            let refusal = parse(status, body.to_string().as_bytes()).unwrap();
            assert_eq!(refusal.over.limit, expected);
            let mut error =
                RunError::new("provider", "host summary", provider_codes::PROVIDER_ERROR);
            refusal.classify(&mut error);
            let wire = run_error_wire(error);
            assert!(!wire.to_string().contains(marker), "{wire}");
            assert_eq!(wire["provider_code"], "media_limit_exceeded");
            assert_eq!(wire["detail"]["limit"], json!(expected));
        }
    }

    #[test]
    fn only_recorded_media_refusal_shapes_override_the_provider_error() {
        let anthropic = include_bytes!(
            "../../../thalamus-harness-module/test-vectors/provider-media-refusals-v2/anthropic-count-400.json"
        );
        let large = include_bytes!(
            "../../../thalamus-harness-module/test-vectors/provider-media-refusals-v2/anthropic-request-bytes-413.json"
        );
        let openai = include_bytes!(
            "../../../thalamus-harness-module/test-vectors/provider-media-refusals-v2/openai-chat-count-400.json"
        );
        let gemini =
            include_bytes!("../../../thalamus-harness-module/test-vectors/provider-media-refusals-v2/gemini-count-500.json");
        let responses = include_bytes!(
            "../../../thalamus-harness-module/test-vectors/provider-media-refusals-v2/openai-responses-count-200.sse"
        );
        assert!(parse(500, gemini).is_none());
        assert!(parse(200, responses).is_none());
        assert!(parse(400, large).is_none());
        assert!(parse(413, anthropic).is_none());
        assert_eq!(
            parse(400, anthropic).unwrap().over,
            MediaOver::new(MediaLimit::Count, Some(600), Some(601))
        );
        assert_eq!(
            anthropic_count("too many images and documents: 10 + 3 > 12"),
            Some((13, 12))
        );
        assert_eq!(
            anthropic_count("too many images and documents: 10 + 3 > 12. Please try again"),
            None
        );
        assert_eq!(
            anthropic_count("too many images and documents: 9 + 3 > 12"),
            None
        );
        for (status, body, limit) in [
            (400, anthropic.as_slice(), MediaLimit::Count),
            (413, large.as_slice(), MediaLimit::RequestBytes),
            (400, openai.as_slice(), MediaLimit::Count),
        ] {
            let refusal = parse(status, body).unwrap();
            let mut error = RunError::new(
                "permanent",
                "host trimmed the message",
                provider_codes::CONTEXT_OVERFLOW,
            );
            refusal.classify(&mut error);
            assert_eq!(error.provider_code, "media_limit_exceeded");
            let wire = run_error_wire(error);
            assert_eq!(wire["detail"], json!({"limit":limit}));
            assert_eq!(of_run(&wire).unwrap().limit, limit);
        }
    }

    #[test]
    fn provider_media_refusal_fixtures_use_synthetic_trace_metadata() {
        let anthropic: Value = serde_json::from_str(include_str!(
            "../../../thalamus-harness-module/test-vectors/provider-media-refusals-v2/anthropic-count-400.json"
        ))
        .unwrap();
        assert!(
            anthropic["request_id"] == "req_000000000000000000000000",
            "the Anthropic request ID must be synthetic"
        );

        let response = include_str!(
            "../../../thalamus-harness-module/test-vectors/provider-media-refusals-v2/openai-responses-count-200.sse"
        )
        .lines()
        .filter_map(|line| line.strip_prefix("data: "))
        .map(|data| serde_json::from_str::<Value>(data).unwrap())
        .find(|event| event["type"] == "response.failed")
        .unwrap();
        let response = &response["response"];
        assert!(
            response["id"] == "resp_00000000000000000000000000000000000000000000000000",
            "the OpenAI response ID must be synthetic"
        );
        assert!(
            response["created_at"] == 1_700_000_000,
            "the OpenAI creation time must be synthetic"
        );
        assert!(
            response["model"] == "sample-model",
            "the OpenAI model must be a placeholder"
        );
    }
}
