use cortexkit_role_compaction::read::Role;
use cortexkit_role_compaction::view::{Edit, EditOp, InsertAt, InsertedMessage, View};
use serde_json::{json, Value};

use cortexkit_compaction_view::render::PlanItem;

use super::host_plan;
use crate::neutral::{number, opencode1, Known};

/// A window numbered above `checkpoint`, after a cut whose message none of these tests'
/// entries hold.
fn window(checkpoint: u64) -> crate::neutral::views::WindowBase {
    crate::neutral::views::WindowBase {
        through: "before-the-window".into(),
        ordinal: 0,
        checkpoint,
    }
}

fn entries() -> Vec<cortexkit_role_compaction::read::Entry> {
    let messages = vec![
        json!({"info": {"id": "u1", "role": "user", "time": {"created": 1}},
               "parts": [{"id": "t1", "type": "text", "text": "old question"}]}),
        json!({"info": {"id": "a1", "role": "assistant", "time": {"created": 2}, "finish": "stop"},
               "parts": [{"id": "x1", "type": "text", "text": "old answer"}]}),
        json!({"info": {"id": "u2", "role": "user", "time": {"created": 3}},
               "parts": [{"id": "t2", "type": "text", "text": "keep"},
                         {"id": "t3", "type": "text", "text": "drop me"}]}),
        json!({"info": {"id": "a2", "role": "assistant", "time": {"created": 4}, "finish": "stop"},
               "parts": [{"id": "ss", "type": "step-start"},
                         {"id": "x2", "type": "text", "text": "answer"}]}),
    ];
    let mut entries = opencode1::entries(&messages, 1, &Known::default()).unwrap();
    number(20, &mut entries);
    entries
}

#[test]
fn a_view_becomes_items_with_the_parts_it_drops_named() {
    let entries = entries();
    let view = View::seal(
        1,
        vec![
            Edit::new(
                1,
                EditOp::Cut {
                    through: "a1".into(),
                },
            ),
            Edit::new(
                1,
                EditOp::Insert {
                    at: InsertAt::Start,
                    message: InsertedMessage::new(
                        "head",
                        Role::User,
                        vec!["what came before".into()],
                    ),
                },
            ),
            Edit::new(
                1,
                EditOp::Drop {
                    mid: "u2".into(),
                    part: Some("t3".into()),
                },
            ),
        ],
    );
    let plan = host_plan(&entries, Some(&view), Some(&window(20))).unwrap();
    let wire = serde_json::to_value(&plan).unwrap();
    let items: Vec<(&str, &str)> = wire["items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|item| {
            let name = item["mid"].as_str().or(item["id"].as_str()).unwrap();
            (item["item"].as_str().unwrap(), name)
        })
        .collect();
    assert_eq!(
        items,
        [("insert", "head"), ("entry", "u2"), ("entry", "a2")]
    );
    assert_eq!(
        wire["drop"],
        json!({"u2": ["t3"]}),
        "the step marker isn't named"
    );
    assert_eq!(wire["through"], "a2");
    assert_eq!(wire["last_tag"], 25);
    let kept: Vec<Value> = wire["items"][1]["parts"].as_array().unwrap().clone();
    assert_eq!(kept, [json!({"id": "t2", "tag": 23, "prefix": true})]);
}

#[test]
fn with_no_view_everything_is_kept_and_an_empty_session_counts_from_the_checkpoint() {
    let entries = entries();
    let plan = host_plan(&entries, None, Some(&window(20))).unwrap();
    assert_eq!(plan.items.len(), 4);
    assert!(plan.drop.is_empty());
    // A part the view drops still holds its number, so newer parts never reuse it.
    let last = View::seal(
        1,
        vec![Edit::new(
            1,
            EditOp::Drop {
                mid: "a2".into(),
                part: Some("x2".into()),
            },
        )],
    );
    let plan = host_plan(&entries, Some(&last), Some(&window(20))).unwrap();
    // A message left with no part is left out whole, step marker and all.
    let named: Vec<&str> = plan
        .items
        .iter()
        .filter_map(|item| match item {
            PlanItem::Entry { mid, .. } => Some(mid.as_str()),
            PlanItem::Insert { .. } => None,
        })
        .collect();
    assert_eq!(named, ["u1", "a1", "u2"]);
    assert_eq!(plan.last_tag, 25);
    let empty = host_plan(&[], None, Some(&window(7))).unwrap();
    assert_eq!(
        (empty.items.len(), empty.through, empty.last_tag),
        (0, None, 7)
    );
}

/// Where the render vectors live: the plugin's test of `shim/plan.mjs` renders each
/// case's plan with the view library's WebAssembly build and compares the texts the
/// model sees with `expected`, which the library's own rendering produced here.
const RENDER_VECTORS: &str =
    "crates/thalamus-harness-module/src/neutral/vectors/render-plan-opencode1.json";

fn digest_of(entries: &[cortexkit_role_compaction::read::Entry], mid: &str, part: &str) -> String {
    let entry = entries.iter().find(|entry| entry.mid == mid).unwrap();
    entry
        .parts
        .iter()
        .find(|p| p.id == part)
        .unwrap()
        .digest
        .clone()
}

fn tag_of(entries: &[cortexkit_role_compaction::read::Entry], mid: &str, part: &str) -> u64 {
    let entry = entries.iter().find(|entry| entry.mid == mid).unwrap();
    entry
        .parts
        .iter()
        .find(|p| p.id == part)
        .unwrap()
        .tag
        .unwrap()
}

fn render_case() -> Value {
    let sign = '\u{a7}';
    let tool = |id: &str, state: Value| json!({"id": id, "type": "tool", "callID": format!("call_{id}"), "tool": "bash", "state": state});
    let image = json!({"id": "img", "type": "file", "mime": "image/png", "url": "data:image/png;base64,AAAA"});
    let messages = vec![
        json!({"info": {"id": "u0", "role": "user", "time": {"created": 1}},
               "parts": [{"id": "q0", "type": "text", "text": "first question"}]}),
        json!({"info": {"id": "a0", "role": "assistant", "time": {"created": 2}, "finish": "stop"},
               "parts": [{"id": "r0", "type": "text", "text": "first answer"}]}),
        json!({"info": {"id": "u1", "role": "user", "time": {"created": 3}},
               "parts": [{"id": "q1", "type": "text", "text": "look at this"}, image.clone()]}),
        json!({"info": {"id": "a1", "role": "assistant", "time": {"created": 4}, "finish": "tool-calls"},
        "parts": [
            {"id": "ss", "type": "step-start"},
            {"id": "th", "type": "reasoning", "text": "hm", "metadata": {"anthropic": {"signature": "sig"}}},
            {"id": "sep", "type": "text", "text": ""},
            {"id": "x1", "type": "text", "text": format!("{sign}9{sign} an answer")},
            tool("ok", json!({"status": "completed", "input": {"path": "a.rs"}, "output": "fine", "time": {"start": 1, "end": 2}})),
            tool("err", json!({"status": "error", "input": {}, "error": "boom"})),
            tool("int", json!({"status": "error", "input": {}, "error": "stopped",
                               "metadata": {"interrupted": true, "output": "partial"}})),
            tool("pic", json!({"status": "completed", "input": {}, "output": "", "time": {"start": 1, "end": 2},
                               "attachments": [image.clone()]})),
            tool("big", json!({"status": "completed", "input": {}, "output": "a very long output", "time": {"start": 1, "end": 2}})),
            tool("old", json!({"status": "completed", "input": {}, "output": "pruned", "time": {"start": 1, "end": 2, "compacted": 3}})),
        ]}),
        json!({"info": {"id": "u2", "role": "user", "time": {"created": 5}},
               "parts": [{"id": "k", "type": "text", "text": "keep"}, {"id": "d", "type": "text", "text": "drop me"}]}),
        json!({"info": {"id": "a2", "role": "assistant", "time": {"created": 6}, "finish": "stop"},
               "parts": [{"id": "only", "type": "text", "text": format!("{sign}7{sign}")}]}),
    ];
    let checkpoint = 30;
    let mut entries = opencode1::entries(&messages, 1, &Known::default()).unwrap();
    number(checkpoint, &mut entries);
    let big = tag_of(&entries, "a1", "big");
    let view = View::seal(
        3,
        vec![
            Edit::new(
                1,
                EditOp::Cut {
                    through: "a0".into(),
                },
            ),
            Edit::new(
                1,
                EditOp::Insert {
                    at: InsertAt::Start,
                    message: InsertedMessage::new(
                        "head",
                        Role::User,
                        vec!["what came before".into()],
                    ),
                },
            ),
            Edit::new(
                2,
                EditOp::Drop {
                    mid: "u2".into(),
                    part: Some("d".into()),
                },
            ),
            Edit::new(
                3,
                EditOp::Replace {
                    mid: "a1".into(),
                    part: "big".into(),
                    field: "output".into(),
                    value: json!(format!("[dropped {sign}{big}{sign}]")),
                    expect: digest_of(&entries, "a1", "big"),
                },
            ),
            Edit::new(
                3,
                EditOp::Replace {
                    mid: "a1".into(),
                    part: "ok".into(),
                    field: "input.path".into(),
                    value: json!("[cut]"),
                    expect: digest_of(&entries, "a1", "ok"),
                },
            ),
        ],
    );
    let plan = host_plan(&entries, Some(&view), Some(&window(checkpoint))).unwrap();
    let expected = expected_texts(&entries, &view);
    json!({"name": "every_kind_with_a_cut_drops_and_replaces", "messages": messages,
           "plan": plan, "expected": expected})
}

/// What the model sees for each message under `view`, as the view library renders it.
fn expected_texts(entries: &[cortexkit_role_compaction::read::Entry], view: &View) -> Vec<Value> {
    cortexkit_compaction_view::render::apply(entries, view)
        .unwrap()
        .iter()
        .map(|message| {
            let source = match &message.source {
                cortexkit_compaction_view::render::Source::Entry { mid, .. } => mid.clone(),
                cortexkit_compaction_view::render::Source::Inserted { id } => id.clone(),
            };
            let texts: Vec<String> = message
                .parts
                .iter()
                .filter_map(|part| message.wire_text(part))
                .collect();
            json!({"source": source, "texts": texts})
        })
        .collect()
}

/// Compare a render vector file with what the library renders now, or rewrite it when
/// `THALAMUS_WRITE_RENDER_VECTORS` is set.
fn check_render_vectors(file: &str, about: &str, cases: Vec<Value>) {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .join(file);
    let current = json!({"about": about, "cases": cases});
    let text = serde_json::to_string_pretty(&current).unwrap() + "\n";
    if std::env::var_os("THALAMUS_WRITE_RENDER_VECTORS").is_some() {
        std::fs::write(&path, text).unwrap();
        return;
    }
    let stored = std::fs::read_to_string(&path).unwrap_or_default();
    assert_eq!(
        stored, text,
        "{file} is stale; rewrite it with THALAMUS_WRITE_RENDER_VECTORS=1"
    );
}

/// Keeps the render vectors equal to what the library renders. Set
/// `THALAMUS_WRITE_RENDER_VECTORS=1` to rewrite the files after changing a case.
#[test]
fn the_render_vectors_are_what_the_library_renders() {
    check_render_vectors(
        RENDER_VECTORS,
        "OpenCode 1 messages, the render plan the module builds for them under a view, and the texts the model sees as the view library renders them (expected). Generated by neutral::plan::tests::the_render_vectors_are_what_the_library_renders; the plugin's shim/plan.mjs must render the same texts from the plan.",
        vec![render_case()],
    );
    check_render_vectors(
        PI_RENDER_VECTORS,
        "Pi journal entries, the render plan the module builds for them under a view, and the texts the model sees as the view library renders them (expected), one list per entry: a tool call's result text counts with the entry holding the call. Generated by neutral::plan::tests::the_render_vectors_are_what_the_library_renders; the extension's head/plan.mjs must render the same texts from the plan.",
        vec![pi_render_case()],
    );
}

const PI_RENDER_VECTORS: &str = "pi-extension/thalamus/test/vectors/render-plan-pi.json";

fn pi_render_case() -> Value {
    let sign = '\u{a7}';
    let at = |second: u32| format!("2026-11-02T10:00:{second:02}.000Z");
    let message = |id: &str, second: u32, message: Value| json!({"type": "message", "id": id, "parentId": null, "timestamp": at(second), "message": message});
    let image = json!({"type": "image", "data": "AAAA", "mimeType": "image/png"});
    let rows = vec![
        message(
            "u0",
            0,
            json!({"role": "user", "content": "first question", "timestamp": 0}),
        ),
        message(
            "a0",
            1,
            json!({"role": "assistant", "stopReason": "stop",
            "content": [{"type": "text", "text": "first answer"}]}),
        ),
        message(
            "u1",
            2,
            json!({"role": "user", "timestamp": 1,
            "content": [{"type": "text", "text": "look at this"}, image.clone()]}),
        ),
        message(
            "a1",
            3,
            json!({"role": "assistant", "stopReason": "toolUse", "content": [
            {"type": "thinking", "thinking": "plan", "thinkingSignature": "sig"},
            {"type": "text", "text": ""},
            {"type": "text", "text": format!("{sign}9{sign} an answer")},
            {"type": "toolCall", "id": "ok", "name": "read", "arguments": {"path": "a.rs"}},
            {"type": "toolCall", "id": "err", "name": "bash", "arguments": {"command": "x"}},
            {"type": "toolCall", "id": "pic", "name": "shot", "arguments": {}},
            {"type": "toolCall", "id": "big", "name": "bash", "arguments": {"command": "y"}},
            {"type": "toolCall", "id": "gone", "name": "bash", "arguments": {"command": "z"}}]}),
        ),
        message(
            "r1",
            4,
            json!({"role": "toolResult", "toolCallId": "ok", "toolName": "read", "isError": false,
            "content": [{"type": "text", "text": "fine"}, {"type": "text", "text": "second block"}]}),
        ),
        message(
            "r2",
            5,
            json!({"role": "toolResult", "toolCallId": "err", "toolName": "bash", "isError": true,
            "content": [{"type": "text", "text": "boom"}]}),
        ),
        message(
            "r3",
            6,
            json!({"role": "toolResult", "toolCallId": "pic", "toolName": "shot", "isError": false,
            "content": [image.clone()]}),
        ),
        message(
            "r4",
            7,
            json!({"role": "toolResult", "toolCallId": "big", "toolName": "bash", "isError": false,
            "content": [{"type": "text", "text": "a very long output"}]}),
        ),
        message(
            "r5",
            8,
            json!({"role": "toolResult", "toolCallId": "gone", "toolName": "bash", "isError": false,
            "content": [{"type": "text", "text": "not needed"}]}),
        ),
        message(
            "u2",
            9,
            json!({"role": "user", "timestamp": 2, "content": [
            {"type": "text", "text": "keep"}, {"type": "text", "text": "drop me"}]}),
        ),
        message(
            "a2",
            10,
            json!({"role": "assistant", "stopReason": "stop",
            "content": [{"type": "text", "text": format!("{sign}7{sign}")}]}),
        ),
    ];
    let checkpoint = 30;
    let mut entries = crate::neutral::pi::entries(&rows, 1, &Known::default()).unwrap();
    number(checkpoint, &mut entries);
    let big = tag_of(&entries, "a1", "big");
    let view = View::seal(
        3,
        vec![
            Edit::new(
                1,
                EditOp::Cut {
                    through: "a0".into(),
                },
            ),
            Edit::new(
                1,
                EditOp::Insert {
                    at: InsertAt::Start,
                    message: InsertedMessage::new(
                        "head",
                        Role::User,
                        vec!["what came before".into()],
                    ),
                },
            ),
            Edit::new(
                2,
                EditOp::Drop {
                    mid: "u2".into(),
                    part: Some("1".into()),
                },
            ),
            Edit::new(
                2,
                EditOp::Drop {
                    mid: "a1".into(),
                    part: Some("gone".into()),
                },
            ),
            Edit::new(
                3,
                EditOp::Replace {
                    mid: "a1".into(),
                    part: "big".into(),
                    field: "output".into(),
                    value: json!(format!("[dropped {sign}{big}{sign}]")),
                    expect: digest_of(&entries, "a1", "big"),
                },
            ),
            Edit::new(
                3,
                EditOp::Replace {
                    mid: "a1".into(),
                    part: "ok".into(),
                    field: "input.path".into(),
                    value: json!("[cut]"),
                    expect: digest_of(&entries, "a1", "ok"),
                },
            ),
        ],
    );
    let plan = host_plan(&entries, Some(&view), Some(&window(checkpoint))).unwrap();
    json!({"name": "every_kind_with_a_cut_drops_and_replaces", "rows": rows,
           "plan": plan, "expected": expected_texts(&entries, &view)})
}

/// A request's estimate counts the history its view renders: what a cut leaves out
/// isn't sent, so it isn't counted, while the view's inserted head is.
#[test]
fn an_estimate_counts_only_what_the_view_renders() {
    let mut messages = vec![
        json!({"info": {"id": "u0", "role": "user", "time": {"created": 1}},
        "parts": [{"id": "t0", "type": "text", "text": "x".repeat(40_000)}]}),
    ];
    messages.push(
        json!({"info": {"id": "a0", "role": "assistant", "time": {"created": 2}, "finish": "stop"},
        "parts": [{"id": "x0", "type": "text", "text": "y".repeat(40_000)}]}),
    );
    messages.push(
        json!({"info": {"id": "u1", "role": "user", "time": {"created": 3}},
        "parts": [{"id": "t1", "type": "text", "text": "new question"}]}),
    );
    let mut entries = opencode1::entries(&messages, 1, &Known::default()).unwrap();
    number(0, &mut entries);
    let whole = super::rendered_tokens(&entries, None, None);
    assert!(whole > 20_000, "{whole}");
    let view = View::seal(
        1,
        vec![
            Edit::new(
                1,
                EditOp::Cut {
                    through: "a0".into(),
                },
            ),
            Edit::new(
                1,
                EditOp::Insert {
                    at: InsertAt::Start,
                    message: InsertedMessage::new("head", Role::User, vec!["z".repeat(400)]),
                },
            ),
        ],
    );
    let cut = super::rendered_tokens(&entries, Some(&view), None);
    assert!(
        (100..200).contains(&cut),
        "the cut history was counted: {cut}"
    );
}
