use hyper::StatusCode;
use serde_json::Value;

const ERROR_INFO: &str = "type.googleapis.com/google.rpc.ErrorInfo";

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Outcome {
    Exhausted { resets_at_ms: Option<u64> },
    TransientBackoff,
    SignedOut { condition: &'static str },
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
                let condition = match detail["reason"].as_str() {
                    Some("TOS_VIOLATION") => "provider_suspended",
                    Some("VALIDATION_REQUIRED") => "provider_verification_required",
                    Some("ACCOUNT_INELIGIBLE") => "provider_ineligible",
                    _ => continue,
                };
                return Outcome::SignedOut { condition };
            }
            Outcome::Refusal
        }
        StatusCode::UNAUTHORIZED => Outcome::Unauthorized,
        _ => Outcome::Refusal,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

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
                Outcome::SignedOut { condition }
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
}
