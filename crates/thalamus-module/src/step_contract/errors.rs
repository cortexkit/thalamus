//! Gateway failures, with no outcome that authorizes raw-request forwarding.

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Failure {
    Terminal {
        code: String,
        message: String,
    },
    Unavailable {
        code: String,
        message: String,
    },
    Refused {
        code: String,
        message: String,
        retryable: bool,
    },
}

impl Failure {
    pub fn local(code: &str) -> Self {
        Self::Refused {
            code: code.into(),
            message: code.into(),
            retryable: true,
        }
    }

    /// The client's own status classification, checked by its tests. The proxy does
    /// not use it: on the provider wire only the terminal protected-tool refusal is a
    /// 400, so the lane maps failures itself (`cc_step_lane::failure_outcome`).
    #[cfg(test)]
    pub fn http_status(&self) -> u16 {
        match self {
            Self::Terminal { .. } => 400,
            Self::Unavailable { .. } => 503,
            Self::Refused {
                retryable: true, ..
            } => 503,
            Self::Refused {
                retryable: false, ..
            } => 400,
        }
    }
}

pub fn peer_failure(code: &str, provider_code: Option<&str>, message: &str) -> Failure {
    // Required tool results that exceed the window, and messages that cannot fit
    // a transport frame, need caller action. Retrying cannot reduce those bytes.
    if code == "protected_tool_results_over_limit"
        || provider_code == Some("protected_tool_results_over_limit")
        || code == "provider_message_too_large"
    {
        return Failure::Terminal {
            code: provider_code
                .filter(|c| *c == "protected_tool_results_over_limit")
                .unwrap_or(code)
                .into(),
            message: message.into(),
        };
    }
    match code {
        "store_unavailable" | "store_opening" | "store_lease_wait" | "store_open_failed" => {
            Failure::Unavailable {
                code: code.into(),
                message: message.into(),
            }
        }
        _ => Failure::Refused {
            code: code.into(),
            message: message.into(),
            // Retryability allows another managed attempt, never successful raw forwarding.
            // `lineage_not_head` is MC's named form of the lineage refusal it used to send as
            // `invalid_params`, so it keeps that code's outcome; only the reason gets clearer.
            retryable: !matches!(
                code,
                "invalid_params"
                    | "lineage_not_head"
                    | "not_subscribed"
                    | "misconfigured"
                    | "window_too_small"
            ),
        },
    }
}

/// An ERROR frame always becomes Failure, never a successful role result parsed
/// from its diagnostic message. Otherwise an unknown code could bypass refusal.
pub(super) fn module_result(code: &str, message: &str) -> Result<Vec<u8>, Failure> {
    match code {
        "protected_tool_results_over_limit"
        | "provider_message_too_large"
        | "store_unavailable"
        | "store_opening"
        | "store_lease_wait"
        | "store_open_failed"
        | "invalid_params"
        | "lineage_not_head"
        | "not_subscribed"
        | "misconfigured"
        | "window_too_small"
        | "transient"
        | "provider_busy"
        | "history_unreadable"
        | "transform_failed" => Err(peer_failure(code, None, message)),
        _ => Err(Failure::Refused {
            code: code.into(),
            message: message.into(),
            retryable: true,
        }),
    }
}
