use cortexkit_anthropic_policy as policy;
use hyper::{header::HeaderValue, HeaderMap};
use std::{
    collections::BTreeMap,
    time::{Duration, UNIX_EPOCH},
};
use thalamus_core::upstream_credential::{
    AttemptClassification, AuthHeaderRules, AuthKind, CredentialError, LimitClassifier,
};

fn auth(kind: AuthKind) -> policy::AuthKind {
    match kind {
        AuthKind::AnthropicOAuth => policy::AuthKind::OAuth,
        AuthKind::AnthropicApiKey => policy::AuthKind::ApiKey,
    }
}

pub fn header_rules(kind: AuthKind) -> AuthHeaderRules {
    let rules = policy::header_policy(auth(kind), policy::Features::default());
    AuthHeaderRules {
        name: rules.credential.name,
        prefix: rules.credential.prefix,
        x_app: rules.x_app,
    }
}

pub fn merge_betas(
    headers: &mut HeaderMap,
    additional: &[&str],
    kind: AuthKind,
) -> Result<(), CredentialError> {
    let mut lines = headers
        .get_all("anthropic-beta")
        .iter()
        .map(|value| value.to_str().map_err(|_| CredentialError::InvalidHeader))
        .collect::<Result<Vec<_>, _>>()?;
    lines.extend_from_slice(additional);
    let required = policy::header_policy(auth(kind), policy::Features::default());
    if let Some(beta) = required.beta.as_deref() {
        lines.push(beta);
    }
    let mut merged =
        policy::merge_beta_headers(lines).map_err(|_| CredentialError::InvalidHeader)?;
    if kind == AuthKind::AnthropicApiKey {
        merged = policy::remove_beta_token([&merged], policy::OAUTH_BETA)
            .map_err(|_| CredentialError::InvalidHeader)?;
    }
    headers.remove("anthropic-beta");
    if !merged.is_empty() {
        headers.insert(
            "anthropic-beta",
            HeaderValue::from_str(&merged).map_err(|_| CredentialError::InvalidHeader)?,
        );
    }
    Ok(())
}

/// Report numeric quota values and only the enumerated status/window names.
/// Arbitrary unified headers could echo credentials; they are not quota evidence.
pub fn quota_headers(headers: &HeaderMap) -> BTreeMap<String, String> {
    let mut quota = policy::collect_unified_quota_headers(
        headers
            .iter()
            .map(|(name, value)| (name.as_str(), value.as_bytes())),
    );
    quota.retain(|name, value| {
        if value.len() > 64 {
            return false;
        }
        match name.as_str() {
            "anthropic-ratelimit-unified-5h-utilization"
            | "anthropic-ratelimit-unified-7d-utilization" => value
                .parse::<f64>()
                .is_ok_and(|n| n.is_finite() && n >= 0.0),
            "anthropic-ratelimit-unified-reset"
            | "anthropic-ratelimit-unified-5h-reset"
            | "anthropic-ratelimit-unified-7d-reset" => value.parse::<u64>().is_ok(),
            "anthropic-ratelimit-unified-status" => {
                matches!(value.as_str(), "allowed" | "allowed_warning" | "rejected")
            }
            "anthropic-ratelimit-unified-representative-claim" => {
                matches!(value.as_str(), "five_hour" | "seven_day" | "5h" | "7d")
            }
            _ => false,
        }
    });
    quota
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FrameOrigin {
    Upstream,
    Local,
}

pub fn confirmed_fence(
    origin: FrameOrigin,
    quota: &BTreeMap<String, String>,
) -> Option<Option<u64>> {
    if origin != FrameOrigin::Upstream {
        return None;
    }
    let mut exhausted = false;
    let mut reset: Option<u64> = Some(0);
    for window in ["5h", "7d"] {
        let prefix = format!("anthropic-ratelimit-unified-{window}");
        if quota
            .get(&format!("{prefix}-utilization"))
            .and_then(|v| v.parse::<f64>().ok())
            .is_some_and(|v| v.is_finite() && v >= 1.0)
        {
            exhausted = true;
            let next = quota
                .get(&format!("{prefix}-reset"))
                .and_then(|v| v.parse::<u64>().ok())
                .map(|v| v.saturating_mul(1000));
            reset = match (reset, next) {
                (Some(a), Some(b)) => Some(a.max(b)),
                _ => None,
            };
        }
    }
    exhausted.then_some(reset)
}

pub struct AnthropicPolicy;
impl AnthropicPolicy {
    pub fn classify_response(
        kind: AuthKind,
        status: u16,
        headers: &HeaderMap,
        body: &str,
        now_ms: u64,
    ) -> AttemptClassification {
        let limit = policy::classify_account_limit_exhausted(
            status,
            headers
                .iter()
                .filter_map(|(n, v)| v.to_str().ok().map(|v| (n.as_str(), v))),
            body,
            UNIX_EPOCH + Duration::from_millis(now_ms),
        );
        if let Some(limit) = limit {
            return AttemptClassification::AccountLimit {
                reset_at_ms: limit.resets_at_ms,
            };
        }
        if kind == AuthKind::AnthropicApiKey
            && status == 400
            && policy::credit_balance_exhausted(body)
        {
            return AttemptClassification::AccountLimit { reset_at_ms: None };
        }
        match status {
            200..=299 => AttemptClassification::Success,
            401 => AttemptClassification::AuthenticationFailure,
            429 => AttemptClassification::RateLimited,
            529 | 503 => AttemptClassification::Overload,
            _ => AttemptClassification::ShapeEnforcement,
        }
    }
}
impl LimitClassifier for AnthropicPolicy {
    fn classify(&self, kind: AuthKind, status: u16, headers: &HeaderMap) -> AttemptClassification {
        Self::classify_response(kind, status, headers, "", super::WallClock.now_ms())
    }
}
use thalamus_core::upstream_credential::Clock;
