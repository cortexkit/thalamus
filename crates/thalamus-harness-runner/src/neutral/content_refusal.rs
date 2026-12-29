//! Recognize provider safety refusals in host error messages, not in reply text.

use cortexkit_role_llm_runner::causes::ContentPolicy;
use serde_json::Value;

/// A safety refusal and its subject, when the provider names one. Pass only text
/// from an error or a trusted refusal field, never an assistant message or a tool result.
pub fn parse(message: &str) -> Option<ContentPolicy> {
    let message = message.trim();
    parse_message(message).or_else(|| {
        // The stored error may be Pi's whole HTTP envelope rather than just the message.
        if !message.starts_with("OpenAI API error (")
            && !message.as_bytes().first().is_some_and(u8::is_ascii_digit)
        {
            return None;
        }
        let (status, body) = pi_ai_error_envelope(message)?;
        if matches!(status, 400 | 422) {
            provider_body(body)
        } else {
            None
        }
    })
}

fn parse_message(message: &str) -> Option<ContentPolicy> {
    let message = message.trim();
    // Google's Antigravity HTTP error message. FAILED_PRECONDITION alone does not
    // identify a safety refusal. The gateway prefixes this message before storing it.
    const GOOGLE_HTTP: &str = "The response was blocked by content safety filters.";
    if message == GOOGLE_HTTP
        || message.strip_prefix("Google refused the request. Google says: ") == Some(GOOGLE_HTTP)
    {
        return Some(ContentPolicy::Other);
    }
    if let Some(about) = claude_code_details(message) {
        return Some(about);
    }
    // OpenCode 2 prefixes Anthropic's stop explanation; pi-ai can forward it bare.
    let explanation = message
        .strip_prefix("Provider blocked the response: ")
        .unwrap_or(message);
    if explanation == "Cyber safeguards flagged this message."
        || explanation.starts_with("Cyber safeguards flagged this message. ")
    {
        return Some(ContentPolicy::Security);
    }
    // OpenAI's provider wording, with or without the code OpenCode 2 prefixes.
    let openai = message.strip_prefix("cyber_policy: ").unwrap_or(message);
    const OPENAI_CYBER: &str = "This content was flagged for possible cybersecurity risk.";
    if openai
        .strip_prefix(OPENAI_CYBER)
        .is_some_and(|tail| tail.is_empty() || tail.starts_with(' '))
    {
        return Some(ContentPolicy::Security);
    }
    // Anthropic's stop explanation as relayed by pi-ai (or the Pi sign-in provider).
    if let Some(category) = message
        .strip_prefix("Claude refused this request (stop_reason: refusal, category: ")
        .and_then(|category| category.strip_suffix(")."))
        .filter(|category| {
            !category.is_empty()
                && category
                    .bytes()
                    .all(|b| b.is_ascii_lowercase() || b == b'_')
        })
    {
        return Some(anthropic_category(category));
    }
    match message {
        "The model refused to complete the request"
        | "Claude refused this request (stop_reason: refusal)."
        | "Provider stopped with: sensitive" => return Some(ContentPolicy::Other), // pi-ai Anthropic
        "Provider finish_reason: content_filter" // pi-ai OpenAI Completions
        | "Response incomplete: content_filter" => return Some(ContentPolicy::Other), // pi-ai OpenAI Responses
        "Provider stopped with: guardrail_intervened" // pi-ai Bedrock Converse
        | "Provider stopped with: content_filtered" => return Some(ContentPolicy::Other),
        _ => {}
    }
    // pi-ai's Google clients append an explanation and safety ratings to a prompt
    // block when Google supplies them. The reason is the first clause, not the ratings.
    let reason = if let Some(block) = message
        .strip_prefix("Google prompt blocked: ")
        .or_else(|| message.strip_prefix("Google Vertex prompt blocked: "))
    {
        block.split_once(". ").map_or(block, |(reason, _)| reason)
    } else {
        message.strip_prefix("Provider stopped with: ")?
    };
    google_reason(reason)
}

/// Claude Code includes the Anthropic category in the native API error it shows
/// on a terminal refusal. Read that field only under the fixed safeguards heading.
fn claude_code_details(message: &str) -> Option<ContentPolicy> {
    let (model, warning) = message
        .strip_prefix("API Error: ")?
        .split_once("'s safeguards flagged ")?;
    if model.is_empty() || model.contains(['\n', '\r']) {
        return None;
    }
    let sections = warning
        .strip_prefix("this message (https://www.anthropic.com/legal/aup).")
        .or_else(|| warning.strip_prefix("this session (https://www.anthropic.com/legal/aup)."))?;
    let (_, details) = sections.split_once("\n\nDetails: `[")?;
    let (category, tail) = details.split_once("]`")?;
    if tail.is_empty() || tail.starts_with("\n\n") {
        Some(anthropic_category(category))
    } else {
        None
    }
}

/// Anthropic's `stop_details.category` for `stop_reason: refusal`.
fn anthropic_category(category: &str) -> ContentPolicy {
    match category {
        "cyber" => ContentPolicy::Security,
        "bio" => ContentPolicy::Biology,
        _ => ContentPolicy::Other,
    }
}

/// Anthropic's terminal stop reason as reported on the Claude Code `result` frame.
pub fn anthropic_terminal_refusal(reason: Option<&str>) -> bool {
    reason == Some("refusal")
}

/// Google Gemini's structured block or finish reason, not a safety rating from an answer.
fn google_reason(reason: &str) -> Option<ContentPolicy> {
    match reason {
        "SAFETY" | "PROHIBITED_CONTENT" | "BLOCKLIST" | "SPII" | "MODEL_ARMOR" => {
            Some(ContentPolicy::Other)
        }
        _ => None,
    }
}

/// An OpenAI or Google HTTP error body. Do not look inside request echoes or
/// arbitrary detail fields: providers may put user-supplied text there.
pub fn provider_body(body: &str) -> Option<ContentPolicy> {
    let payload: Value = serde_json::from_str(body).ok()?;
    let error = &payload["error"];
    match error["code"].as_str() {
        Some("content_filter") => Some(ContentPolicy::Other),
        Some("cyber_policy") => Some(ContentPolicy::Security),
        Some("bio_policy") => Some(ContentPolicy::Biology),
        _ => parse_message(error["message"].as_str()?),
    }
}

/// The status and body of pi-ai's HTTP errors. Its error-body client writes `429: <body>`
/// or `OpenAI API error (429): <body>`; a number elsewhere in prose is not status evidence.
pub(crate) fn pi_ai_error_envelope(message: &str) -> Option<(u16, &str)> {
    if let Some((status, body)) = message.split_once(": ") {
        if !status.is_empty() && status.bytes().all(|byte| byte.is_ascii_digit()) {
            if let Ok(status) = status.parse::<u16>() {
                return Some((status, body));
            }
        }
    }
    let (prefix, body) = message.split_once("): ")?;
    let (name, status) = prefix.rsplit_once(" (")?;
    if name.is_empty() || status.is_empty() || !status.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    Some((status.parse::<u16>().ok()?, body))
}

#[cfg(test)]
mod tests;
