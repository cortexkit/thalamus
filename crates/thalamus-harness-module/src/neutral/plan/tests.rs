use ck_contract_draft::read::Role;
use ck_contract_draft::view::{Edit, EditOp, InsertAt, InsertedMessage, View};
use serde_json::{json, Value};

use compaction_view::render::PlanItem;

use super::host_plan;
use crate::neutral::{number, opencode1, Known};

fn entries() -> Vec<ck_contract_draft::read::Entry> {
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
                    message: InsertedMessage {
                        id: "head".into(),
                        role: Role::User,
                        texts: vec!["what came before".into()],
                    },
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
    let plan = host_plan(&entries, Some(&view), 20).unwrap();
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
    let plan = host_plan(&entries, None, 20).unwrap();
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
    let plan = host_plan(&entries, Some(&last), 20).unwrap();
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
    let empty = host_plan(&[], None, 7).unwrap();
    assert_eq!(
        (empty.items.len(), empty.through, empty.last_tag),
        (0, None, 7)
    );
}

/// Where the render vectors live: the plugin's test of `shim/plan.mjs` renders each
/// case's plan with the view library's WebAssembly build and compares the texts the
/// model sees with `expected`, which the library's own rendering produced here.
const RENDER_VECTORS: &str = "opencode-plugin/thalamus/test/vectors/render-plan-opencode1.json";

fn digest_of(entries: &[ck_contract_draft::read::Entry], mid: &str, part: &str) -> String {
    let entry = entries.iter().find(|entry| entry.mid == mid).unwrap();
    entry
        .parts
        .iter()
        .find(|p| p.id == part)
        .unwrap()
        .digest
        .clone()
}

fn tag_of(entries: &[ck_contract_draft::read::Entry], mid: &str, part: &str) -> u64 {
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
                    message: InsertedMessage {
                        id: "head".into(),
                        role: Role::User,
                        texts: vec!["what came before".into()],
                    },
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
    let plan = host_plan(&entries, Some(&view), checkpoint).unwrap();
    let rendered = compaction_view::render::apply(&entries, &view).unwrap();
    let expected: Vec<Value> = rendered
        .iter()
        .map(|message| {
            let source = match &message.source {
                compaction_view::render::Source::Entry { mid, .. } => mid.clone(),
                compaction_view::render::Source::Inserted { id } => id.clone(),
            };
            let texts: Vec<String> = message
                .parts
                .iter()
                .filter_map(|part| message.wire_text(part))
                .collect();
            json!({"source": source, "texts": texts})
        })
        .collect();
    json!({"name": "every_kind_with_a_cut_drops_and_replaces", "messages": messages,
           "plan": plan, "expected": expected})
}

/// Keeps the render vectors equal to what the library renders. Set
/// `THALAMUS_WRITE_RENDER_VECTORS=1` to rewrite the file after changing a case.
#[test]
fn the_render_vectors_are_what_the_library_renders() {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .join(RENDER_VECTORS);
    let current = json!({
        "about": "OpenCode 1 messages, the render plan the module builds for them under a view, and the texts the model sees as the view library renders them (expected). Generated by neutral::plan::tests::the_render_vectors_are_what_the_library_renders; the plugin's shim/plan.mjs must render the same texts from the plan.",
        "cases": [render_case()],
    });
    let text = serde_json::to_string_pretty(&current).unwrap() + "\n";
    if std::env::var_os("THALAMUS_WRITE_RENDER_VECTORS").is_some() {
        std::fs::write(&path, text).unwrap();
        return;
    }
    let stored = std::fs::read_to_string(&path).unwrap_or_default();
    assert_eq!(
        stored, text,
        "the render vectors are stale; rewrite them (see the doc comment)"
    );
}
