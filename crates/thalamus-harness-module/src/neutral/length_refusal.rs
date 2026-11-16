//! Whether a model provider's error says the request was too long for the model, and the
//! counts it states.
//!
//! A runner never decides a request is too long by its own size estimate (compaction
//! contract RD4): only the model provider's refusal says so. Each host leaves the
//! provider's words somewhere (OpenCode 2's stored error, Pi's `errorMessage`, Claude
//! Code's result), and this one parser reads them all, from the error's message or the
//! raw response body. It recognises exactly these forms:
//!
//! - Anthropic: `prompt is too long: N tokens > M maximum`, and the bare
//!   `Prompt is too long` Claude Code reduces it to (no counts);
//! - OpenAI: the error code `context_length_exceeded`, and the messages
//!   `maximum context length is M tokens. However, your messages resulted in N tokens`
//!   and `maximum context length is M tokens. However, you requested N tokens`;
//! - Gemini: `The input token count (N) exceeds the maximum number of tokens allowed (M)`.
//!
//! Anything else, another 400 or a rate limit included, is not a length refusal.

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
    // ASCII lowercasing keeps every byte offset, so positions found in `lower` hold in
    // `text` too; the phrases differ only in case between providers and hosts.
    let lower = text.to_ascii_lowercase();
    anthropic(&lower)
        .or_else(|| openai(&lower))
        .or_else(|| gemini(&lower))
}

/// `prompt is too long: N tokens > M maximum`, or the bare `prompt is too long`.
fn anthropic(lower: &str) -> Option<LengthRefusal> {
    let at = lower.find("prompt is too long")?;
    let rest = &lower[at + "prompt is too long".len()..];
    let counted = || {
        let rest = rest.strip_prefix(':')?.trim_start();
        let (request, rest) = number(rest)?;
        let rest = rest.trim_start().strip_prefix("tokens")?.trim_start();
        let rest = rest.strip_prefix('>')?.trim_start();
        let (limit, rest) = number(rest)?;
        rest.trim_start()
            .starts_with("maximum")
            .then_some((request, limit))
    };
    Some(match counted() {
        Some((request, limit)) => LengthRefusal {
            request_tokens: Some(request),
            limit: Some(limit),
        },
        None => LengthRefusal::default(),
    })
}

/// The code `context_length_exceeded`, or `maximum context length is M tokens`
/// followed by `resulted in N tokens` or `you requested N tokens`.
fn openai(lower: &str) -> Option<LengthRefusal> {
    const MAXIMUM: &str = "maximum context length is ";
    let limit = lower.find(MAXIMUM).and_then(|at| {
        let (limit, rest) = number(&lower[at + MAXIMUM.len()..])?;
        rest.trim_start()
            .starts_with("tokens")
            .then_some((limit, rest))
    });
    if limit.is_none() && !lower.contains("context_length_exceeded") {
        return None;
    }
    let request = limit.and_then(|(_, rest)| {
        ["resulted in ", "you requested "]
            .iter()
            .find_map(|phrase| {
                let at = rest.find(phrase)?;
                let (request, after) = number(&rest[at + phrase.len()..])?;
                after.trim_start().starts_with("tokens").then_some(request)
            })
    });
    Some(LengthRefusal {
        request_tokens: request,
        limit: limit.map(|(limit, _)| limit),
    })
}

/// `the input token count (N) exceeds the maximum number of tokens allowed (M)`.
fn gemini(lower: &str) -> Option<LengthRefusal> {
    const COUNT: &str = "the input token count (";
    const ALLOWED: &str = "exceeds the maximum number of tokens allowed (";
    let at = lower.find(COUNT)?;
    let (request, rest) = number(&lower[at + COUNT.len()..])?;
    let rest = rest.strip_prefix(')')?.trim_start();
    let (limit, rest) = number(rest.strip_prefix(ALLOWED)?)?;
    rest.starts_with(')').then_some(LengthRefusal {
        request_tokens: Some(request),
        limit: Some(limit),
    })
}

/// The decimal number `text` starts with, and the text after it.
fn number(text: &str) -> Option<(u64, &str)> {
    let end = text
        .find(|c: char| !c.is_ascii_digit())
        .unwrap_or(text.len());
    Some((text[..end].parse().ok()?, &text[end..]))
}

#[cfg(test)]
mod tests;
