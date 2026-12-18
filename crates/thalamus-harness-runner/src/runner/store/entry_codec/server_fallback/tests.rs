use super::super::{for_profile, EntryCodec};
use cortexkit_role_llm_runner::display::host_codes;
use serde_json::{json, Value};

const BOUNDARY: &str = "cortexkit-server-fallback-v1:claude-fable-5-2|claude-opus-4-8";
const USAGE: &str = "cortexkit-server-fallback-usage-v1:not usage JSON";
const USAGE_WITH_MODELS: &str = r#"cortexkit-server-fallback-usage-v1:{"iterations":[{"type":"message","model":"claude-fable-5-2","input_tokens":120,"output_tokens":0},{"type":"fallback_message","model":"claude-opus-4-8","input_tokens":120,"output_tokens":96}]}"#;

fn assistant(profile: &str, content: Vec<Value>) -> Value {
    match profile {
        "opencode-v2" => json!({"type":"assistant", "content": content}),
        "pi" => json!({"type":"message", "message":{"role":"assistant", "content":content}}),
        _ => unreachable!(),
    }
}

fn signed(profile: &str, signature: &str) -> Value {
    match profile {
        "opencode-v2" => json!({"type":"reasoning", "text":"", "native":{"signature":signature}}),
        "pi" => json!({"type":"thinking", "thinking":"", "thinkingSignature":signature}),
        _ => unreachable!(),
    }
}

fn check(codec: &dyn EntryCodec, row: &Value, parts: &[&str], fallback: Option<[&str; 2]>) {
    let facts = codec.server_fallback_facts(row);
    let hosts: Vec<_> = facts
        .host_parts
        .iter()
        .map(|fact| fact.part.as_str())
        .collect();
    assert_eq!(hosts, parts, "{row}");
    for part in facts.host_parts {
        assert_eq!(part.host_code.as_deref(), Some(host_codes::SERVER_FALLBACK));
    }
    assert_eq!(
        serde_json::to_value(facts.model_fallback).unwrap(),
        fallback.map_or(
            Value::Null,
            |[requested, answered]| json!({"requested":requested, "answered":answered})
        ),
        "{row}"
    );
}

#[test]
fn server_fallback_markers_require_the_native_signature_on_an_assistant_reasoning_part() {
    for profile in ["opencode-v2", "pi"] {
        let codec = for_profile(profile).unwrap();
        let marker = signed(profile, BOUNDARY);
        let mut wrong_role = assistant(profile, vec![marker.clone()]);
        match profile {
            "opencode-v2" => wrong_role["type"] = json!("user"),
            "pi" => wrong_role["message"]["role"] = json!("user"),
            _ => unreachable!(),
        }
        check(codec, &wrong_role, &[], None);

        let mut wrong_kind = marker;
        wrong_kind["type"] = json!("text");
        check(codec, &assistant(profile, vec![wrong_kind]), &[], None);
        let wrong_field = match profile {
            "opencode-v2" => json!({"type":"reasoning", "text":BOUNDARY,
                "signature":BOUNDARY, "state":{"signature":BOUNDARY}, "thinkingSignature":BOUNDARY}),
            "pi" => json!({"type":"thinking", "thinking":BOUNDARY,
                "signature":BOUNDARY, "native":{"signature":BOUNDARY}}),
            _ => unreachable!(),
        };
        check(codec, &assistant(profile, vec![wrong_field]), &[], None);
        check(codec, &assistant(profile, vec![]), &[], None);
        check(
            codec,
            &assistant(
                profile,
                vec![
                    signed(profile, &format!("ordinary:{BOUNDARY}")),
                    signed(
                        profile,
                        "Cortexkit-server-fallback-v1:claude-one|claude-two",
                    ),
                ],
            ),
            &[],
            None,
        );
    }
}

#[test]
fn server_fallback_markers_label_usage_and_malformed_boundaries_without_claiming_a_handoff() {
    for profile in ["opencode-v2", "pi"] {
        let codec = for_profile(profile).unwrap();
        let row = |signatures: &[&str]| {
            assistant(
                profile,
                signatures
                    .iter()
                    .map(|signature| signed(profile, signature))
                    .collect(),
            )
        };
        check(codec, &row(&[USAGE]), &["0"], None);
        check(codec, &row(&[USAGE_WITH_MODELS]), &["0"], None);
        for suffix in [
            "",
            "claude-uno|",
            "|claude-dos",
            "claude-|claude-dos",
            "claude-uno|claude-uno",
            "claude-uno|claude-dos|claude-tres",
            "claude-uno|other-dos",
            "claude-uno|claude-dos\n",
            " claude-uno|claude-dos",
            "claude-uno|claude_dos",
            "claude-uno|claude-dós",
            &format!("claude-uno|claude-{}", "x".repeat(122)),
        ] {
            let malformed = format!("cortexkit-server-fallback-v1:{suffix}");
            check(codec, &row(&[&malformed]), &["0"], None);
            check(codec, &row(&[&malformed, BOUNDARY]), &["0", "1"], None);
            check(codec, &row(&[BOUNDARY, &malformed]), &["0", "1"], None);
        }
        let conflicting = "cortexkit-server-fallback-v1:claude-fable-5-2|claude-sonnet-4-6";
        for duplicate in [BOUNDARY, conflicting] {
            check(
                codec,
                &row(&[BOUNDARY, USAGE, duplicate]),
                &["0", "1", "2"],
                None,
            );
        }

        let longest = format!("CLAUDE-{}", "X".repeat(121));
        let exact = format!("cortexkit-server-fallback-v1:{longest}|Claude-Dos");
        check(
            codec,
            &row(&[USAGE, &exact]),
            &["0", "1"],
            Some([&longest, "Claude-Dos"]),
        );
    }
}
