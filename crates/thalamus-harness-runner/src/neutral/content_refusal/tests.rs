use super::*;

#[test]
fn provider_safety_refusal_messages_keep_the_subject() {
    use ContentPolicy::{Biology, Other, Security};
    for (message, about) in [
        ("Provider blocked the response: Cyber safeguards flagged this message. If this is legitimate security work, contact support.", Security),
        ("Cyber safeguards flagged this message.", Security),
        ("cyber_policy: This content was flagged for possible cybersecurity risk. Try a different request.", Security),
        ("Claude refused this request (stop_reason: refusal, category: bio).", Biology),
        ("Claude refused this request (stop_reason: refusal, category: cyber).", Security),
        ("Claude refused this request (stop_reason: refusal, category: safety).", Other),
        ("API Error: Opus 5.5's safeguards flagged this session (https://www.anthropic.com/legal/aup). You may be seeing this for the first time.\n\nDetails: `[bio]`\n\nRequest ID: req_refused_third", Biology),
        ("API Error: Opus 5.5's safeguards flagged this message (https://www.anthropic.com/legal/aup). This sometimes happens with safe, normal conversations.\n\nDetails: `[cyber]`", Security),
        ("Claude refused this request (stop_reason: refusal).", Other),
        ("The model refused to complete the request", Other),
        ("Provider stopped with: sensitive", Other),
        ("Provider finish_reason: content_filter", Other),
        ("Response incomplete: content_filter", Other),
        ("Provider stopped with: guardrail_intervened", Other),
        ("Provider stopped with: content_filtered", Other),
        ("Provider stopped with: SAFETY", Other),
        ("Provider stopped with: PROHIBITED_CONTENT", Other),
        ("Provider stopped with: BLOCKLIST", Other),
        ("Provider stopped with: SPII", Other),
        ("Provider stopped with: MODEL_ARMOR", Other),
        ("Google prompt blocked: SAFETY", Other),
        ("Google Vertex prompt blocked: SAFETY. Safety rating: HARM_CATEGORY_HARASSMENT (HIGH)", Other),
        ("The response was blocked by content safety filters.", Other),
        ("Google refused the request. Google says: The response was blocked by content safety filters.", Other),
    ] {
        assert_eq!(parse(message), Some(about), "{message}");
    }
}

#[test]
fn merely_quoting_a_policy_refusal_is_not_a_provider_safety_refusal() {
    for message in [
        "Quota exceeded for safety checks.",
        "API key refused. Sign in again to use safety filters.",
        "FAILED_PRECONDITION",
        "Invalid request: safety settings must be an array.",
        "Prompt is too long: 213456 tokens > 200000 maximum. The response was blocked by content safety filters.",
        "Image exceeds size limit; consult the safety filters documentation.",
        "I cannot help with that request for safety reasons.",
        "The response was blocked by content safety filters. That's what the example says.",
        "Assistant: The model refused to complete the request",
        "Tool output: Provider finish_reason: content_filter",
        "API Error: Opus 5.5 rejected an invalid request.\n\nDetails: `[cyber]`",
        "Tool output: API Error: Opus 5.5's safeguards flagged this message (https://www.anthropic.com/legal/aup).\n\nDetails: `[bio]`",
        "Provider stopped with: MAX_TOKENS",
        "Provider stopped with: SAFETY_SETTINGS_INVALID",
        "Provider stopped with: IMAGE_OTHER",
        "Provider finish_reason: content_filter_disabled",
        "Google prompt blocked: BLOCK_REASON_UNSPECIFIED",
        "Google Vertex prompt blocked: OTHER. Provider stopped with: SAFETY",
        "Response incomplete: max_output_tokens",
        "Provider stopped with: IMAGE_SAFETY",
        "Claude refused this request (stop_reason: max_tokens, category: bio).",
        "Claude refused this request (stop_reason: refusal, category: bio). I am quoting a refusal.",
    ] {
        assert_eq!(parse(message), None, "{message}");
    }
}

#[test]
fn provider_safety_refusal_details_require_the_error_object() {
    for (body, about) in [
        (
            r#"{"error":{"code":"content_filter","message":"The provider refused the answer."}}"#,
            Some(ContentPolicy::Other),
        ),
        (
            r#"{"error":{"code":"cyber_policy","message":"The provider refused the answer."}}"#,
            Some(ContentPolicy::Security),
        ),
        (
            r#"{"error":{"code":400,"status":"FAILED_PRECONDITION","message":"The response was blocked by content safety filters."}}"#,
            Some(ContentPolicy::Other),
        ),
        (
            r#"{"error":{"status":"FAILED_PRECONDITION","message":"Invalid request."}}"#,
            None,
        ),
        (
            r#"{"role":"assistant","content":"The response was blocked by content safety filters."}"#,
            None,
        ),
        (
            r#"{"error":{"code":"invalid_request_error","details":[{"message":"Provider finish_reason: content_filter"}]}}"#,
            None,
        ),
    ] {
        assert_eq!(provider_body(body), about, "{body}");
    }
    let pi = r#"OpenAI API error (400): {"error":{"code":"bio_policy","message":"The provider refused the answer."}}"#;
    assert_eq!(parse(pi), Some(ContentPolicy::Biology));
}
