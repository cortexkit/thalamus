//! Why an item of a plan couldn't be fetched, as a refused message says it
//! (`fetch_unavailable`, llm-runner §10.1).
use super::*;
use crate::native_tools::OpenSessionError;

/// The provider answered with an error, or with something that can't be read.
pub(super) const REFUSED: &str = "refused";
/// The provider's answer can't be read. The runner's own word: a provider sent no code.
pub(crate) const INVALID_ANSWER: &str = "invalid_answer";
const TIMEOUT: &str = "timeout";

/// The most bytes of each of a provider's own words that a refusal repeats.
const PROVIDER_TEXT_BYTES: usize = 512;

/// The provider gave no answer that says more than `reason`, so asking again may help.
pub(super) fn unavailable(provider: &str, reason: &str) -> Refusal {
    Refusal::new(
        errors::FETCH_UNAVAILABLE,
        "a required plan item could not be fetched",
        Some(json!({"provider": provider, "reason": reason})),
    )
}

/// The provider answered `op` with an error. `fetch_unavailable` alone says that asking again
/// helps, so the detail decides that by the error's own code: the provider's, or the daemon's
/// for a route that didn't open.
pub(super) fn refused(
    provider: &str,
    op: &str,
    code: &str,
    message: Option<&str>,
    field: Option<&str>,
) -> Refusal {
    let retryable =
        errors::is_retryable(code) || subc_protocol::error_codes::is_retryable_route_open(code);
    let mut detail =
        json!({"provider": provider, "reason": REFUSED, "op": op, "retryable": retryable});
    let said = [
        ("provider_code", Some(code)),
        ("message", message),
        ("field", field),
    ];
    for (name, text) in said {
        let Some(text) = text.filter(|text| !text.is_empty()) else {
            continue;
        };
        let end = text.floor_char_boundary(PROVIDER_TEXT_BYTES);
        detail[name] = json!(text[..end]);
        if end < text.len() {
            detail[format!("{name}_truncated")] = json!(true);
        }
    }
    let code = detail["provider_code"].as_str().unwrap_or_default();
    let sentence = format!("provider {provider} refused the fetch: {code}");
    Refusal::new(errors::FETCH_UNAVAILABLE, &sentence, Some(detail))
}

/// Why one tool catalog, or the text in it, wasn't fetched.
#[derive(Debug, Default)]
pub(super) struct Missed {
    pub reason: &'static str,
    pub code: Option<String>,
    message: Option<String>,
    field: Option<String>,
    causes: Vec<Value>,
}

impl Missed {
    pub fn because(reason: &'static str) -> Self {
        Self {
            reason,
            ..Self::default()
        }
    }

    pub fn timeout() -> Self {
        Self::because(TIMEOUT)
    }

    pub fn from_catalog(error: OpenSessionError) -> Self {
        let refused = |code: &str, field: Option<&str>| Self {
            code: Some(code.into()),
            field: field.map(str::to_owned),
            ..Self::because(REFUSED)
        };
        match error {
            OpenSessionError::NativePresetInvalid { .. } => {
                refused("invalid_request", Some("preset"))
            }
            OpenSessionError::ScopeNotCarrier => refused("scope_not_carrier", None),
            OpenSessionError::NativeCatalogRefused { code, said, .. } => Self {
                message: said.message,
                causes: said.causes,
                ..refused(&code, said.field.as_deref())
            },
            // The scoped fetch says no more about these than that no answer came.
            _ => Self::timeout(),
        }
    }

    pub fn refusal(self, provider: &str) -> Refusal {
        let refusal = match &self.code {
            Some(code) => refused(
                provider,
                cortexkit_role_tool_provider::ops::TOOL_CATALOG,
                code,
                self.message.as_deref(),
                self.field.as_deref(),
            ),
            None => unavailable(provider, self.reason),
        };
        refusal.with_origin_causes(&json!({"causes": self.causes}), provider)
    }
}
