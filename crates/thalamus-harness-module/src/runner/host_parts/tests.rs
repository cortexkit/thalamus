use super::*;
use cortexkit_role_llm_runner::display::{OtherPart, TextPart};
use serde_json::json;

fn row(role: &str) -> DisplayRow {
    DisplayRow::new(
        role,
        vec![
            DisplayPart::Text(TextPart::new("0", "start long\n")),
            DisplayPart::Text(TextPart::new("1", "[Request interrupted by user]")),
            DisplayPart::Other(OtherPart::new("2", "image")),
        ],
    )
}

/// A user row's parts named by the facts are marked, with the fact's code when it has
/// one; the rest, and every part of another role's row, stay as projected.
#[test]
fn a_rows_named_parts_are_marked_and_nothing_else() {
    let facts = [
        HostPart::new("1").with_host_code("interrupted"),
        HostPart::new("2"),
    ];
    let mut marked = row("user");
    mark_row(&mut marked, &facts);
    assert_eq!(
        serde_json::to_value(&marked.parts).unwrap(),
        json!([
            {"type": "text", "part": "0", "text": "start long\n"},
            {"type": "text", "part": "1", "text": "[Request interrupted by user]",
                "host": true, "host_code": "interrupted"},
            {"type": "other", "part": "2", "kind": "image", "host": true},
        ])
    );
    for role in ["assistant", "system", "synthetic"] {
        let mut other = row(role);
        mark_row(&mut other, &facts);
        assert_eq!(other, row(role), "{role}");
    }
    let mut untouched = row("user");
    mark_row(&mut untouched, &[]);
    assert_eq!(untouched, row("user"));
}

/// A `tag_read` part is host-written when the entry's own facts name its key, with their
/// code, or when the entry is OpenCode 2's native `synthetic` message, with no code.
#[test]
fn a_tag_read_part_is_host_written_from_the_entrys_facts_or_a_native_synthetic_row() {
    let entry = json!({"mid": "m", "message": {"role": "user"},
        "host_parts": [{"part": "1", "host_code": "interrupted"}, {"part": "2"}]});
    let harness = crate::claude_code::HARNESS;
    assert_eq!(
        tag_read_host(harness, &entry, "1"),
        Some(Some("interrupted".into()))
    );
    assert_eq!(tag_read_host(harness, &entry, "2"), Some(None));
    assert_eq!(tag_read_host(harness, &entry, "0"), None);
    let plain = json!({"mid": "m", "message": {"role": "user", "content": "hi"}});
    assert_eq!(tag_read_host(harness, &plain, "0"), None);
    let synthetic =
        json!({"mid": "msg_s", "message": {"id": "msg_s", "type": "synthetic", "text": "note"}});
    assert_eq!(
        tag_read_host(crate::opencode2::HARNESS, &synthetic, "0"),
        Some(None)
    );
    let user = json!({"mid": "msg_u", "message": {"id": "msg_u", "type": "user", "text": "hi"}});
    assert_eq!(tag_read_host(crate::opencode2::HARNESS, &user, "0"), None);
    // Only OpenCode 2's native type says so.
    assert_eq!(
        tag_read_host(crate::pi_head::HARNESS, &synthetic, "0"),
        None
    );
}
