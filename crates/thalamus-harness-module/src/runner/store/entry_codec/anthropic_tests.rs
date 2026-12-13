use crate::runner::store::entry_codec::anthropic::Anthropic;
use crate::runner::store::entry_codec::EntryCodec;
use serde_json::json;

#[test]
fn a_body_names_no_id_so_its_id_comes_from_the_index() {
    let message = json!({"role": "user", "content": "hello"});
    let decoded = Anthropic.decode(&message);
    assert_eq!(decoded.mid, None);
    assert!(Anthropic.ids_from_index());
    let decoded = crate::runner::store::entry_codec::decode_with_id(&Anthropic, &message, "abc.1");
    assert_eq!(decoded.mid, Some("abc.1"));
    assert_eq!(decoded.role, Some("user"));
    assert!(decoded.turn);
    // A body that names its own id keeps it, whatever the caller passes, so a mismatch
    // stays visible to the caller's check.
    let pi_row = json!({"type": "message", "id": "e1", "timestamp": "2026-11-04T04:00:00.250Z",
        "message": {"role": "user", "content": "hi"}});
    let pi =
        crate::runner::store::entry_codec::for_profile(crate::compaction::PI_SERIALIZER_PROFILE)
            .unwrap();
    assert_eq!(
        crate::runner::store::entry_codec::decode_with_id(pi, &pi_row, "other").mid,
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
fn a_merged_mid_turn_send_is_not_a_new_turn() {
    use crate::claude_code::stream::prompt_text::{STEER_TAIL, STEER_WRAPPER};
    let result = json!({"type": "tool_result", "tool_use_id": "toolu_1", "content": "echo: hi"});
    let text = |words: &str| json!({"type": "text", "text": words});
    let message = |content| json!({"role": "user", "content": content});
    let first = format!("{STEER_WRAPPER}go on{STEER_TAIL}");
    let second = format!("{STEER_WRAPPER}also add this{STEER_TAIL}");
    for content in [
        vec![result.clone(), text(&first)],
        vec![result.clone(), text(&format!("{first}\n")), text(&second)],
        vec![result.clone(), text(&first), text(&second)],
    ] {
        let value = message(content);
        assert!(!Anthropic.decode(&value).turn, "{value}");
    }
    for content in [
        vec![
            result.clone(),
            text("[Request interrupted by user for tool use]"),
        ],
        vec![result.clone(), text("my next prompt")],
        vec![result.clone(), text(&first), text("my next prompt")],
        vec![result.clone(), text(&format!("{first}\n"))],
        vec![result, text(&format!("{first}\n\n")), text(&second)],
    ] {
        let value = message(content);
        assert!(Anthropic.decode(&value).turn, "{value}");
    }
}

#[test]
fn the_merged_steer_words_are_a_numbered_user_text_part() {
    use crate::claude_code::stream::prompt_text::{STEER_TAIL, STEER_WRAPPER};
    let wrapped = format!("{STEER_WRAPPER}go on{STEER_TAIL}");
    let message = json!({"role":"user", "content": [
        {"type":"tool_result", "tool_use_id":"a", "content":"result"},
        {"type":"tool_result", "tool_use_id":"b", "content":"another result"},
        {"type":"text", "text": wrapped}
    ]});
    assert_eq!(Anthropic.numbered_parts(&message, "result", 1), Some(1));
    assert_eq!(
        Anthropic.numbered_parts(&json!({"role":"system", "content":wrapped}), "old", 1),
        Some(0)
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
