use cortexkit_role_llm_runner::{errors::provider_codes, run::RunError};
use hyper::StatusCode;
use serde_json::Value;
use std::time::Duration;

use super::{payer, upload};

const ERROR_INFO: &str = "type.googleapis.com/google.rpc.ErrorInfo";

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Outcome {
    Exhausted {
        resets_at_ms: Option<u64>,
    },
    TransientBackoff,
    /// Google's own trouble. The same request may be answered a little later.
    Unavailable,
    SignedOut {
        condition: &'static str,
        reason: &'static str,
    },
    Unauthorized,
    Refusal,
}

pub(super) fn classify(status: StatusCode, body: &[u8]) -> Outcome {
    let payload: Value = serde_json::from_slice(body).unwrap_or_default();
    let details = payload["error"]["details"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|detail| detail["@type"] == ERROR_INFO);
    match status {
        StatusCode::TOO_MANY_REQUESTS => {
            for detail in details {
                if detail["reason"] == "QUOTA_EXHAUSTED" {
                    let resets_at_ms = detail["metadata"]["quotaResetTimeStamp"]
                        .as_str()
                        .and_then(|value| value.parse::<jiff::Timestamp>().ok())
                        .and_then(|timestamp| timestamp.as_millisecond().try_into().ok());
                    return Outcome::Exhausted { resets_at_ms };
                }
            }
            Outcome::TransientBackoff
        }
        StatusCode::FORBIDDEN => {
            for detail in details {
                let (condition, reason) = match detail["reason"].as_str() {
                    Some("TOS_VIOLATION") => ("provider_suspended", "TOS_VIOLATION"),
                    Some("VALIDATION_REQUIRED") => {
                        ("provider_verification_required", "VALIDATION_REQUIRED")
                    }
                    Some("ACCOUNT_INELIGIBLE") => ("provider_ineligible", "ACCOUNT_INELIGIBLE"),
                    _ => continue,
                };
                return Outcome::SignedOut { condition, reason };
            }
            Outcome::Refusal
        }
        StatusCode::UNAUTHORIZED => Outcome::Unauthorized,
        StatusCode::REQUEST_TIMEOUT => Outcome::Unavailable,
        status if status.is_server_error() => Outcome::Unavailable,
        _ => Outcome::Refusal,
    }
}

/// A request that Google never answered.
pub(super) enum NoAnswer {
    /// No connection, or one that broke.
    Lost,
    /// Google had the request for as long as it is given.
    Silent,
}

impl NoAnswer {
    /// `None` when `refusal` isn't about Google at all.
    pub(super) fn of(refusal: &super::Refusal) -> Option<Self> {
        match refusal.code {
            upload::UNREACHABLE | upload::BROKEN => Some(Self::Lost),
            upload::SILENT => Some(Self::Silent),
            _ => None,
        }
    }

    /// Whether the request is sent again. Not after a silence: Google may have worked on it
    /// all that time, and would again.
    pub(super) fn again(&self) -> bool {
        matches!(self, Self::Lost)
    }
}

/// The time Google's refusal `body` asks to wait, when a header didn't name it.
pub(super) fn retry_delay(body: &[u8]) -> Option<Duration> {
    let payload: Value = serde_json::from_slice(body).ok()?;
    let details = payload["error"]["details"].as_array()?;
    let info = details
        .iter()
        .find(|detail| detail["@type"] == "type.googleapis.com/google.rpc.RetryInfo")?;
    let seconds: f64 = info["retryDelay"]
        .as_str()?
        .strip_suffix('s')?
        .parse()
        .ok()?;
    Duration::try_from_secs_f64(seconds).ok()
}

/// The most of Google's own words that go into a run's error.
const MAX_WORDS: usize = 600;

/// The error a run ends with when Google refused its request with `status` and `body`: what it
/// means, then Google's own words.
pub(super) fn refusal_error(status: StatusCode, body: &[u8], retry: Option<Duration>) -> RunError {
    let payload: Value = serde_json::from_slice(body).unwrap_or_default();
    let words = payload["error"]["message"].as_str().unwrap_or("").trim();
    let too_long = crate::neutral::length_refusal::parse(words).is_some();
    let content_refused = !too_long
        && status == StatusCode::BAD_REQUEST
        && crate::neutral::content_refusal::parse(words).is_some();
    let meaning = match status {
        _ if too_long => "The chat is too long for this model.",
        StatusCode::TOO_MANY_REQUESTS => "Google is limiting this account's requests right now.",
        StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN => {
            "Google refused this account's sign-in."
        }
        status if status.is_server_error() || status == StatusCode::REQUEST_TIMEOUT => {
            "Google's model service isn't available right now."
        }
        _ => "Google refused the request.",
    };
    let message = if words.is_empty() {
        format!("{meaning} (HTTP {})", status.as_u16())
    } else {
        let words: String = words.chars().take(MAX_WORDS).collect();
        format!("{meaning} Google says: {words}")
    };
    let mut error = crate::runner::read::provider_status_error(
        status.as_u16(),
        message,
        payload["error"]["status"].as_str().map(str::to_owned),
        too_long.then_some("prompt_too_long"),
    );
    if content_refused {
        error.provider_code = provider_codes::CONTENT_FILTER.into();
    }
    error.retry_after_secs = retry.map(|wait| wait.as_secs_f64());
    error
}

/// The error for an answer that ended before Google finished it.
pub(super) fn broke_off() -> RunError {
    RunError::new(
        "transient",
        "The connection to Google broke while it was answering.",
        provider_codes::PROVIDER_ERROR,
    )
}

/// The error for an answer, or a request, that Google's safety rules stopped, if `event` of a
/// stream says so.
pub(super) fn blocked(event: &Value) -> Option<RunError> {
    let request = event["promptFeedback"]["blockReason"].as_str();
    let answer = event["candidates"][0]["finishReason"]
        .as_str()
        .filter(|reason| payer::finish_word(Some(reason), false) == Some("content-filter"));
    let (what, reason) = match (request, answer) {
        (Some(reason), _) => ("this request", reason),
        (None, Some(reason)) => ("the answer", reason),
        (None, None) => return None,
    };
    let mut error = RunError::new(
        "permanent",
        format!("Google's safety rules blocked {what} ({reason}). Try to say it differently."),
        provider_codes::CONTENT_FILTER,
    );
    error.provider_detail_code = Some(reason.to_owned());
    Some(error)
}

pub(super) fn account_auth_error(status: StatusCode, reason: &str) -> RunError {
    let message = match reason {
        "TOS_VIOLATION" => "Google suspended this account",
        "VALIDATION_REQUIRED" => "Google requires this account to be verified",
        "ACCOUNT_INELIGIBLE" => "Google found this account ineligible",
        _ => "Google refused the renewed account credentials",
    };
    crate::runner::read::provider_status_error(
        status.as_u16(),
        message.into(),
        Some(reason.into()),
        None,
    )
}

pub(super) fn account_limit_error(resets_at_ms: Option<u64>) -> RunError {
    let mut error = RunError::new(
        "provider_unavailable",
        "the account's usage limit was reached",
        provider_codes::ACCOUNT_LIMIT_EXHAUSTED,
    );
    error.status = Some(429);
    error.provider_detail_code = Some("QUOTA_EXHAUSTED".into());
    error.resets_at_ms = resets_at_ms;
    error
}

/// A Google limit that can only be the five-hour window ends within five hours.
const FIVE_HOURS_MS: u64 = 5 * 60 * 60 * 1000;

/// The window and the quota pool a `QUOTA_EXHAUSTED` refusal for `model` belongs to, in
/// routing's names: `(limit_window, pool)`. An Antigravity login has separate pools for
/// Gemini models and for the others (Claude, GPT), each with a five-hour and a weekly
/// window. Google's refusal names neither, but its reset time tells the window apart: a
/// reset more than five hours away can only be the weekly one. Without a reset time
/// neither can be told, so the whole account is blocked.
pub(crate) fn quota_pool(
    model: &str,
    resets_at_ms: Option<u64>,
    now_ms: u64,
) -> Option<(&'static str, String)> {
    let weekly = resets_at_ms?.saturating_sub(now_ms) > FIVE_HOURS_MS;
    let family = if model.contains("gemini") {
        "gemini"
    } else {
        "3p"
    };
    Some(if weekly {
        ("seven_day", format!("{family}-weekly"))
    } else {
        ("five_hour", format!("{family}-5h"))
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn quota_pool_follows_the_model_family_and_the_reset_distance() {
        let now = 1_000_000_000_000;
        let hour = 60 * 60 * 1000;
        for (model, reset, expected) in [
            (
                "antigravity-gemini-4-neon",
                now + 100 * hour,
                Some(("seven_day", "gemini-weekly")),
            ),
            (
                "gemini-4-neon-high",
                now + 2 * hour,
                Some(("five_hour", "gemini-5h")),
            ),
            (
                "antigravity-claude-sonnet-5-5",
                now + 30 * hour,
                Some(("seven_day", "3p-weekly")),
            ),
            (
                "antigravity-claude-opus-5-5",
                now + 5 * hour,
                Some(("five_hour", "3p-5h")),
            ),
        ] {
            assert_eq!(
                quota_pool(model, Some(reset), now),
                expected.map(|(window, pool)| (window, pool.to_owned())),
                "{model}"
            );
        }
        assert_eq!(quota_pool("antigravity-gemini-4-neon", None, now), None);
        // A reset already passed counts as the short window, never as weekly.
        assert_eq!(
            quota_pool("antigravity-gemini-4-neon", Some(now - hour), now),
            Some(("five_hour", "gemini-5h".to_owned()))
        );
    }

    #[test]
    fn error_info_classification_uses_type_reason_and_http_status_not_message() {
        let body = |kind, reason| {
            serde_json::to_vec(&json!({"error": {
                "message": "QUOTA_EXHAUSTED: TOS_VIOLATION",
                "details": [{"@type": kind, "reason": reason,
                    "metadata": {"quotaResetTimeStamp": "2030-01-01T00:00:00Z"}}]
            }}))
            .unwrap()
        };
        assert_eq!(
            classify(
                StatusCode::TOO_MANY_REQUESTS,
                &body(ERROR_INFO, "QUOTA_EXHAUSTED")
            ),
            Outcome::Exhausted {
                resets_at_ms: Some(1_893_456_000_000)
            }
        );
        assert_eq!(
            classify(
                StatusCode::TOO_MANY_REQUESTS,
                &body("other", "QUOTA_EXHAUSTED")
            ),
            Outcome::TransientBackoff
        );
        assert_eq!(
            classify(
                StatusCode::TOO_MANY_REQUESTS,
                &body(ERROR_INFO, "RATE_LIMIT_EXCEEDED")
            ),
            Outcome::TransientBackoff
        );
        for (reason, condition) in [
            ("TOS_VIOLATION", "provider_suspended"),
            ("VALIDATION_REQUIRED", "provider_verification_required"),
            ("ACCOUNT_INELIGIBLE", "provider_ineligible"),
        ] {
            assert_eq!(
                classify(StatusCode::FORBIDDEN, &body(ERROR_INFO, reason)),
                Outcome::SignedOut { condition, reason }
            );
            assert_eq!(
                classify(StatusCode::FORBIDDEN, &body("other", reason)),
                Outcome::Refusal
            );
        }
        assert_eq!(
            classify(StatusCode::FORBIDDEN, &body(ERROR_INFO, "QUOTA_EXHAUSTED")),
            Outcome::Refusal
        );
        assert_eq!(
            classify(StatusCode::UNAUTHORIZED, b"not JSON"),
            Outcome::Unauthorized
        );
    }

    #[test]
    fn terminal_run_errors_keep_google_reason_and_quota_reset() {
        for (status, reason, message) in [
            (
                StatusCode::FORBIDDEN,
                "TOS_VIOLATION",
                "Google suspended this account",
            ),
            (
                StatusCode::FORBIDDEN,
                "VALIDATION_REQUIRED",
                "Google requires this account to be verified",
            ),
            (
                StatusCode::FORBIDDEN,
                "ACCOUNT_INELIGIBLE",
                "Google found this account ineligible",
            ),
            (
                StatusCode::UNAUTHORIZED,
                "UNAUTHENTICATED",
                "Google refused the renewed account credentials",
            ),
        ] {
            let error = account_auth_error(status, reason);
            assert_eq!(error.class, "auth_required");
            assert_eq!(error.provider_code, "provider_error");
            assert_eq!(error.provider_detail_code.as_deref(), Some(reason));
            assert_eq!(error.status, Some(status.as_u16()));
            assert_eq!(error.message, message);
        }
        for reset in [Some(1_893_456_000_000), None] {
            let error = account_limit_error(reset);
            assert_eq!(error.class, "provider_unavailable");
            assert_eq!(error.provider_code, "account_limit_exhausted");
            assert_eq!(
                error.provider_detail_code.as_deref(),
                Some("QUOTA_EXHAUSTED")
            );
            assert_eq!(error.status, Some(429));
            assert_eq!(error.resets_at_ms, reset);
        }
    }
}
