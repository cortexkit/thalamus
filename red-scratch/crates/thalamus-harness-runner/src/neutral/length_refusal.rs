//! Whether a model provider's error says the request was too long for the model, and the
//! counts it states.
//!
//! A runner never decides a request is too long by its own size estimate (compaction
//! contract RD4): only the model provider's refusal says so. Each host leaves the
//! provider's words somewhere (OpenCode 2's stored error, Pi's `errorMessage`, Claude
//! Code's result). The shared provider classifier reads those words so every host
//! uses the same recognition rules, without estimating counts the provider omitted.

/// A model provider's length refusal: the request's size and the model's limit, each
/// when the provider stated it.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct LengthRefusal {
    /// The refused request's size in tokens, as the provider counted it.
    pub request_tokens: Option<u64>,
    /// The most tokens the model takes, as the provider stated it.
    pub limit: Option<u64>,
}

/// The length refusal `text` states, a provider's error message or raw response body,
/// or `None` when it states none.
pub fn parse(text: &str) -> Option<LengthRefusal> {
    cortexkit_length_refusal::classify_text(text).map(|refusal| LengthRefusal {
        request_tokens: refusal.request_tokens,
        limit: refusal.limit_tokens,
    })
}

#[cfg(test)]
mod tests;
