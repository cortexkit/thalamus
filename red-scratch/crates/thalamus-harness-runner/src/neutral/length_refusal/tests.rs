use super::{parse, LengthRefusal};

fn counted(request: u64, limit: u64) -> Option<LengthRefusal> {
    Some(LengthRefusal {
        request_tokens: Some(request),
        limit: Some(limit),
    })
}

/// The Anthropic Messages refusal body the real-host observations sent, and the message
/// OpenCode 2 keeps from it.
const ANTHROPIC_BODY: &str = r#"{"type":"error","error":{"type":"invalid_request_error","message":"prompt is too long: 213456 tokens > 200000 maximum"}}"#;

/// The OpenAI Chat Completions refusal body the real-host observations sent.
const OPENAI_BODY: &str = r#"{"error":{"message":"This model's maximum context length is 128000 tokens. However, your messages resulted in 140123 tokens. Please reduce the length of the messages.","type":"invalid_request_error","param":"messages","code":"context_length_exceeded"}}"#;

#[test]
fn anthropics_refusal_is_read_with_both_counts_from_its_body_and_its_message() {
    assert_eq!(parse(ANTHROPIC_BODY), counted(213_456, 200_000));
    assert_eq!(
        parse("prompt is too long: 213456 tokens > 200000 maximum"),
        counted(213_456, 200_000)
    );
    // Pi's `errorMessage`: the status, then the body.
    assert_eq!(
        parse(&format!("400 {ANTHROPIC_BODY}")),
        counted(213_456, 200_000)
    );
}

#[test]
fn openais_refusal_is_read_with_both_counts_from_its_body_and_its_message() {
    assert_eq!(parse(OPENAI_BODY), counted(140_123, 128_000));
    assert_eq!(
        parse("This model's maximum context length is 128000 tokens. However, your messages resulted in 140123 tokens. Please reduce the length of the messages."),
        counted(140_123, 128_000)
    );
    // Pi's `errorMessage`: the status, then the inner error object.
    assert_eq!(
        parse(
            r#"400: {"message":"This model's maximum context length is 128000 tokens. However, your messages resulted in 140123 tokens. Please reduce the length of the messages.","type":"invalid_request_error","param":"messages","code":"context_length_exceeded"}"#
        ),
        counted(140_123, 128_000)
    );
    assert_eq!(
        parse("This model's maximum context length is 4097 tokens. However, you requested 4500 tokens (3500 in the messages, 1000 in the completion). Please reduce the length of the messages or completion."),
        counted(4_500, 4_097)
    );
}

#[test]
fn openais_code_alone_is_a_refusal_without_counts() {
    assert_eq!(
        parse(
            r#"{"error":{"message":"Input is too long for requested model.","type":"invalid_request_error","code":"context_length_exceeded"}}"#
        ),
        Some(LengthRefusal::default())
    );
}

#[test]
fn geminis_refusal_is_read_with_both_counts() {
    assert_eq!(
        parse(
            r#"{"error":{"code":400,"message":"The input token count (1250000) exceeds the maximum number of tokens allowed (1048576).","status":"INVALID_ARGUMENT"}}"#
        ),
        counted(1_250_000, 1_048_576)
    );
}

/// Claude Code reduces Anthropic's refusal to these words: still a length refusal, with
/// no count to read.
#[test]
fn a_refusal_that_states_no_counts_is_recognised_without_them() {
    assert_eq!(
        parse("Prompt is too long"),
        Some(LengthRefusal {
            request_tokens: None,
            limit: None,
        })
    );
}

#[test]
fn other_errors_are_not_length_refusals() {
    for text in [
        // Another 400 from each provider.
        r#"{"type":"error","error":{"type":"invalid_request_error","message":"messages: text content blocks must be non-empty"}}"#,
        r#"{"type":"error","error":{"type":"invalid_request_error","message":"max_tokens: 300000 > 128000, which is the maximum allowed number of output tokens for claude-opus-5-5"}}"#,
        r#"{"error":{"message":"max_tokens is too large: 200000. This model supports at most 16384 completion tokens, whereas you provided 200000.","type":"invalid_request_error","param":"max_tokens","code":"invalid_value"}}"#,
        r#"{"error":{"code":400,"message":"Request contains an invalid argument.","status":"INVALID_ARGUMENT"}}"#,
        // Rate limits, which name tokens too.
        r#"{"type":"error","error":{"type":"rate_limit_error","message":"Number of request tokens has exceeded your per-minute rate limit"}}"#,
        r#"{"error":{"message":"Rate limit reached for gpt-5 on tokens per min (TPM): Limit 30000, Used 29000, Requested 2000.","type":"tokens","param":null,"code":"rate_limit_exceeded"}}"#,
        r#"{"error":{"code":429,"message":"Resource has been exhausted (e.g. check quota).","status":"RESOURCE_EXHAUSTED"}}"#,
        "the provider failed",
        "",
    ] {
        assert_eq!(parse(text), None, "{text}");
    }
}
