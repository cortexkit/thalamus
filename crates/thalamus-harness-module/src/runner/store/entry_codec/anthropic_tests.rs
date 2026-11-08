use super::*;
use serde_json::json;

#[test]
fn a_body_names_no_id_so_its_id_comes_from_the_index() {
    let message = json!({"role": "user", "content": "hello"});
    let decoded = Anthropic.decode(&message);
    assert_eq!(decoded.mid, None);
    assert!(Anthropic.ids_from_index());
    let decoded = super::super::decode_with_id(&Anthropic, &message, "abc.1");
    assert_eq!(decoded.mid, Some("abc.1"));
    assert_eq!(decoded.role, Some("user"));
    assert!(decoded.turn);
    // A body that names its own id keeps it, whatever the caller passes, so a mismatch
    // stays visible to the caller's check.
    let pi_row = json!({"type": "message", "id": "e1", "timestamp": "2026-11-04T04:00:00.250Z",
        "message": {"role": "user", "content": "hi"}});
    let pi = super::super::for_profile(crate::compaction::PI_SERIALIZER_PROFILE).unwrap();
    assert_eq!(
        super::super::decode_with_id(pi, &pi_row, "other").mid,
        Some("e1")
    );
}

#[test]
fn tool_results_are_not_a_turn_and_calls_are_found_by_id_and_position() {
    let results = json!({"role": "user", "content": [
        {"type": "tool_result", "tool_use_id": "toolu_1", "content": [{"type": "text", "text": "echo: hi"}]}
    ]});
    assert!(!Anthropic.decode(&results).turn);
    let answer = json!({"role": "assistant", "content": [
        {"type": "thinking", "thinking": "Two reads.", "signature": "sig"},
        {"type": "text", "text": "Calling."},
        {"type": "tool_use", "id": "toolu_1", "name": "echo", "input": {"text": "hi"}},
        {"type": "tool_use", "id": "toolu_2", "name": "read", "input": {"path": "a"}}
    ]});
    let decoded = Anthropic.decode(&answer);
    assert!(decoded.run_facts.assistant && decoded.run_facts.step);
    assert_eq!(decoded.run_facts.finish, None);
    assert_eq!(decoded.native_parts.as_ref().unwrap().len(), 4);
    let call = Anthropic.tool_call(&answer, "toolu_2").unwrap();
    assert_eq!(
        (call.name.as_str(), &call.input),
        ("read", &json!({"path": "a"}))
    );
    assert_eq!(Anthropic.tool_call_at(&answer, 0).unwrap().name, "echo");
    assert!(Anthropic.tool_call_at(&answer, 2).is_none());
    // A system message holding Claude Code's own notice is no turn either.
    assert!(
        !Anthropic
            .decode(&json!({"role": "system", "content": "notice"}))
            .turn
    );
}

#[test]
fn a_description_covers_every_part_and_the_inline_image() {
    use base64::Engine as _;
    let png = base64::engine::general_purpose::STANDARD
        .encode(b"\x89PNG\r\n\x1a\n0000IHDR\0\0\0\x02\0\0\0\x03");
    let message = json!({"role": "user", "content": [
        {"type": "text", "text": "look"},
        {"type": "image", "source": {"type": "base64", "media_type": "image/png", "data": png}}
    ]});
    let (described, parts, media) = Anthropic.describe(&message, false).unwrap();
    assert_eq!(parts.len(), 2);
    assert_eq!(media.len(), 1);
    assert_eq!(media[0].mime, "image/png");
    assert_eq!(
        described.base["content"][1]["source"]["data"]["type"],
        "media_ref"
    );
    // A string body is one part.
    let (_, parts, _) = Anthropic
        .describe(&json!({"role": "user", "content": "plain"}), false)
        .unwrap();
    assert_eq!(parts.len(), 1);
}

/// The runner keeps a message's body itself only when it holds a photo or a file with its
/// bytes inline, among its blocks or in a tool result's: those bytes are then readable once
/// Claude Code's session file is gone. A file named by URL, and a message of text, tool
/// calls or text results, leave the body to the session file.
#[test]
fn only_a_body_holding_inline_media_is_kept() {
    let image = json!({"type": "image", "source": {"type": "base64", "media_type": "image/png", "data": "iVBORw0KGgo="}});
    let document = json!({"type": "document", "source": {"type": "base64", "media_type": "application/pdf", "data": "JVBERg=="}});
    let by_url =
        json!({"type": "image", "source": {"type": "url", "url": "https://example.com/cat.png"}});
    for kept in [
        json!({"role": "user", "content": [{"type": "text", "text": "look"}, image]}),
        json!({"role": "user", "content": [document]}),
        json!({"role": "user", "content": [{"type": "tool_result", "tool_use_id": "toolu_1",
            "content": [{"type": "text", "text": "shot"}, image]}]}),
    ] {
        assert!(Anthropic.keeps_body(&kept), "{kept}");
    }
    for left in [
        json!({"role": "user", "content": "plain"}),
        json!({"role": "user", "content": [by_url]}),
        json!({"role": "assistant", "content": [{"type": "text", "text": "Calling."},
            {"type": "tool_use", "id": "toolu_1", "name": "echo", "input": {}}]}),
        json!({"role": "user", "content": [{"type": "tool_result", "tool_use_id": "toolu_1",
            "content": "echo: hi"}]}),
    ] {
        assert!(!Anthropic.keeps_body(&left), "{left}");
    }
}
