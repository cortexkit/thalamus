use cortexkit_role_compaction::read::Role;
use cortexkit_role_compaction::view::{Edit, EditOp, InsertAt, InsertedMessage, View};
use serde_json::{json, Value};

use cortexkit_compaction_view::render::PlanItem;
use cortexkit_compaction_view::PLAN_VERSION;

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
    let plan = host_plan(&entries, Some(&view), PLAN_VERSION, Some(&window(20))).unwrap();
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
    let plan = host_plan(&entries, None, PLAN_VERSION, Some(&window(20))).unwrap();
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
    let plan = host_plan(&entries, Some(&last), PLAN_VERSION, Some(&window(20))).unwrap();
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
    let empty = host_plan(&[], None, PLAN_VERSION, Some(&window(7))).unwrap();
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
    let plan = host_plan(
        &entries,
        Some(&view),
        PLAN_VERSION,
        Some(&window(checkpoint)),
    )
    .unwrap();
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
    check_vector_file(file, json!({"about": about, "cases": cases}));
}

/// Compare vector file `file` with `current`, or rewrite it when
/// `THALAMUS_WRITE_RENDER_VECTORS` is set.
fn check_vector_file(file: &str, current: Value) {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .join(file);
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
    let mut pi = vec![pi_render_case()];
    pi.extend(ride_cases(&pi_ride_transcript()));
    check_render_vectors(
        PI_RENDER_VECTORS,
        "Pi journal entries, the render plan the module builds for them under a view, and the texts the model sees as the view library renders them (expected), one list per entry: a tool call's result text counts with the entry holding the call, followed by the sends that ride it. Cases with `entries` also give the contract entries, the view's edits and the plan version the plan was built at, which the view library's WebAssembly build must plan the same. Generated by neutral::plan::tests::the_render_vectors_are_what_the_library_renders; the extension's head/plan.mjs and its rides must render the same texts from the plan.",
        pi,
    );
    check_render_vectors(
        OPENCODE2_RENDER_VECTORS,
        "OpenCode 2 session rows, the request messages OpenCode builds from them, the render plan the module builds for them under a view at a plan version, and the texts the model sees (expected), one list per row: a tool call's result text counts with the row holding the call, followed by the sends that ride it. `entries`, `edits` and `version` are what the view library planned, which its WebAssembly build must plan the same. Generated by neutral::plan::tests::the_render_vectors_are_what_the_library_renders; the plugin's render.mjs must render the same texts from the plan.",
        ride_cases(&opencode2_ride_transcript()),
    );
    check_vector_file(RIDE_VECTORS, ride_vectors());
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
    let plan = host_plan(
        &entries,
        Some(&view),
        PLAN_VERSION,
        Some(&window(checkpoint)),
    )
    .unwrap();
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

/// Where the OpenCode 2 render vectors live: the plugin's test renders each case's plan
/// over OpenCode's own request messages, with the view library's WebAssembly build, and
/// compares the texts the model sees with `expected`.
const OPENCODE2_RENDER_VECTORS: &str =
    "opencode2-plugin/thalamus/test/vectors/render-plan-opencode2.json";

/// Where the ride vectors live: the OpenCode 2 plugin's and the Pi extension's tests run
/// each case through their own ride code and compare with `expected`, which the
/// llm-runner contract's shared `rides` helper produced here from that contract's own
/// vectors.
const RIDE_VECTORS: &str = "crates/thalamus-harness-module/src/neutral/vectors/rides.json";

/// A session's host messages carrying rides, as one harness stores them, mapped to
/// contract entries: `host` is what a case's renderer reads (Pi's journal rows, or
/// OpenCode 2's rows plus the request messages OpenCode builds from them). Two tool
/// calls in one reply carry a send each: `ok`'s landed before the module recorded ride
/// forms, `big`'s since.
struct RideTranscript {
    host: Value,
    entries: Vec<cortexkit_role_compaction::read::Entry>,
    /// The entry and part ids of the call whose send landed before ride forms were
    /// recorded, and of the call whose output the views replace.
    ok: (&'static str, String),
    big: (&'static str, String),
}

/// The sends of a [`RideTranscript`], by call key.
fn ride_known(ok: &str, big: &str) -> Known {
    use cortexkit_role_compaction::part::{Delivered, RideForm};
    let mut known = Known::default();
    known.delivered.insert(
        ok.to_owned(),
        vec![Delivered::new(
            "notifier",
            "<reminder>\nread the file again\n</reminder>",
        )],
    );
    known.delivered.insert(
        big.to_owned(),
        vec![
            Delivered::new("notifier", "first note")
                .with_send_id("send-2")
                .with_forms(vec![RideForm::ToolResult]),
            Delivered::new("magic-context", "second note \u{2603}")
                .with_send_id("send-3")
                .with_forms(vec![RideForm::TurnSystem, RideForm::ToolResult]),
        ],
    );
    known
}

fn pi_ride_transcript() -> RideTranscript {
    let at = |second: u32| format!("2026-11-02T11:00:{second:02}.000Z");
    let message = |id: &str, second: u32, message: Value| json!({"type": "message", "id": id, "parentId": null, "timestamp": at(second), "message": message});
    let rows = vec![
        message(
            "u0",
            0,
            json!({"role": "user", "content": "check the files", "timestamp": 0}),
        ),
        message(
            "a0",
            1,
            json!({"role": "assistant", "stopReason": "toolUse", "content": [
            {"type": "text", "text": "reading"},
            {"type": "toolCall", "id": "ok", "name": "read", "arguments": {"path": "a.rs"}},
            {"type": "toolCall", "id": "big", "name": "bash", "arguments": {"command": "y"}}]}),
        ),
        message(
            "r0",
            2,
            json!({"role": "toolResult", "toolCallId": "ok", "toolName": "read", "isError": false,
            "content": [{"type": "text", "text": "fine"}]}),
        ),
        message(
            "r1",
            3,
            json!({"role": "toolResult", "toolCallId": "big", "toolName": "bash", "isError": false,
            "content": [{"type": "text", "text": "a very long output"}]}),
        ),
        message(
            "u1",
            4,
            json!({"role": "user", "content": "next", "timestamp": 4}),
        ),
    ];
    let mut entries = crate::neutral::pi::entries(&rows, 1, &ride_known("ok", "big")).unwrap();
    number(0, &mut entries);
    RideTranscript {
        host: json!({"rows": rows}),
        entries,
        ok: ("a0", "ok".into()),
        big: ("a0", "big".into()),
    }
}

fn opencode2_ride_transcript() -> RideTranscript {
    let rows = vec![
        json!({"id": "u1", "type": "user", "time": {"created": 1}, "text": "check the files"}),
        json!({"id": "a1", "type": "assistant", "time": {"created": 2}, "finish": "tool-calls", "content": [
            {"type": "text", "text": "reading"},
            {"type": "tool", "id": "call_ok", "name": "read",
             "state": {"status": "completed", "input": {"path": "a.rs"}, "content": [{"type": "text", "text": "fine"}]}},
            {"type": "tool", "id": "call_big", "name": "bash",
             "state": {"status": "completed", "input": {"command": "y"}, "content": [{"type": "text", "text": "a very long output"}]}}]}),
        json!({"id": "u2", "type": "user", "time": {"created": 3}, "text": "next"}),
    ];
    // The request OpenCode builds from those rows (`to-llm-message.ts`): each result is
    // its own tool message's part.
    let messages = vec![
        json!({"id": "u1", "role": "user", "content": [{"type": "text", "text": "check the files"}]}),
        json!({"id": "a1", "role": "assistant", "content": [
            {"type": "text", "text": "reading"},
            {"type": "tool-call", "id": "call_ok", "name": "read", "input": {"path": "a.rs"}},
            {"type": "tool-call", "id": "call_big", "name": "bash", "input": {"command": "y"}}]}),
        json!({"role": "tool", "content": [
            {"type": "tool-result", "id": "call_ok", "name": "read", "result": {"type": "text", "value": "fine"}},
            {"type": "tool-result", "id": "call_big", "name": "bash", "result": {"type": "text", "value": "a very long output"}}]}),
        json!({"id": "u2", "role": "user", "content": [{"type": "text", "text": "next"}]}),
    ];
    let known = ride_known("a1/call_ok", "a1/call_big");
    let mut entries = crate::neutral::opencode2::entries(&rows, 1, &known).unwrap();
    number(0, &mut entries);
    RideTranscript {
        host: json!({"rows": rows, "messages": messages}),
        entries,
        ok: ("a1", "1".into()),
        big: ("a1", "2".into()),
    }
}

/// Which sends follow each tool result in a case's expected texts.
#[derive(Clone, Copy)]
enum ExpectedRides {
    /// Every send the part was delivered with: how the renderers placed rides before the
    /// plan listed them, which a view first rendered then must keep rendering.
    AsBefore,
    /// The ones the view library's own rendering keeps.
    Library,
}

/// What the model sees for each message under `edits`: the view library's rendering,
/// with each tool result followed by its rides through the llm-runner contract's shared
/// `rides` helper, the ones `rides` says.
fn texts_with_rides(
    entries: &[cortexkit_role_compaction::read::Entry],
    edits: &[Edit],
    rides: ExpectedRides,
) -> Vec<Value> {
    use cortexkit_compaction_view::render::{apply_edits, Source};
    use cortexkit_role_compaction::part::PartBody;
    use cortexkit_role_compaction::rides::{append, Ride};
    apply_edits(entries, edits)
        .unwrap()
        .iter()
        .map(|message| {
            let source = match &message.source {
                Source::Entry { mid, .. } => mid.clone(),
                Source::Inserted { id } => id.clone(),
            };
            let texts: Vec<String> = message
                .parts
                .iter()
                .filter_map(|part| {
                    let text = message.wire_text(part)?;
                    let PartBody::Tool(tool) = &part.body else {
                        return Some(text);
                    };
                    let delivered = match rides {
                        ExpectedRides::Library => tool.delivered.clone(),
                        ExpectedRides::AsBefore => entries
                            .iter()
                            .find(|entry| entry.mid == source)
                            .and_then(|entry| {
                                entry.parts.iter().find(|stored| stored.id == part.id)
                            })
                            .map(|stored| match &stored.body {
                                PartBody::Tool(stored) => stored.delivered.clone(),
                                _ => Vec::new(),
                            })
                            .unwrap_or_default(),
                    };
                    let rides: Vec<Ride> = delivered
                        .iter()
                        .map(|item| {
                            Ride::new(
                                item.send_id.clone().unwrap_or_default(),
                                &item.sender,
                                "",
                                item.text.clone().unwrap_or_default(),
                            )
                        })
                        .collect();
                    Some(append(&text, &rides))
                })
                .collect();
            json!({"source": source, "texts": texts})
        })
        .collect()
}

/// The ride cases over `transcript`: with no view; a view replacing a result's output
/// that was first rendered at plan version 2, before plans listed rides, and so keeps
/// rendering its rides as then; the same view first rendered at the library's own
/// version, where a replaced output takes its rides with it; and a view that names
/// `delivered`, dropping one result's ride and keeping another's after a replaced output.
fn ride_cases(transcript: &RideTranscript) -> Vec<Value> {
    let entries = &transcript.entries;
    let sign = '\u{a7}';
    let replace = |(mid, part): &(&str, String), field: &str, value: Value| {
        Edit::new(
            1,
            EditOp::Replace {
                mid: (*mid).into(),
                part: part.clone(),
                field: field.into(),
                value,
                expect: digest_of(entries, mid, part),
            },
        )
    };
    let big_tag = tag_of(entries, transcript.big.0, &transcript.big.1);
    let dropped = || {
        replace(
            &transcript.big,
            "output",
            json!(format!("[dropped {sign}{big_tag}{sign}]")),
        )
    };
    let cases: Vec<(&str, Vec<Edit>, u32, ExpectedRides)> = vec![
        (
            "rides_follow_their_results_without_a_view",
            Vec::new(),
            PLAN_VERSION,
            ExpectedRides::AsBefore,
        ),
        (
            "a_view_first_rendered_at_version_2_keeps_the_rides_of_a_replaced_output",
            vec![dropped()],
            2,
            ExpectedRides::AsBefore,
        ),
        (
            "a_view_first_rendered_now_drops_the_rides_of_a_replaced_output",
            vec![dropped()],
            PLAN_VERSION,
            ExpectedRides::Library,
        ),
        (
            "a_view_naming_delivered_keeps_only_what_it_lists",
            vec![
                replace(&transcript.ok, "delivered", json!([])),
                dropped(),
                replace(&transcript.big, "delivered", json!([1])),
            ],
            PLAN_VERSION,
            ExpectedRides::Library,
        ),
    ];
    cases
        .into_iter()
        .map(|(name, edits, version, rides)| {
            let view = View::seal(1, edits.clone());
            let plan =
                host_plan(entries, (!edits.is_empty()).then_some(&view), version, None).unwrap();
            let mut case = transcript.host.clone();
            case["name"] = json!(name);
            case["entries"] = json!(entries);
            case["edits"] = json!(edits);
            case["version"] = json!(version);
            case["plan"] = json!(plan);
            case["expected"] = json!(texts_with_rides(entries, &edits, rides));
            case
        })
        .collect()
}

/// The llm-runner contract's own ride vectors (`result-rides.json`), each case's
/// expected bytes produced by the contract's shared `rides` helper: `strings` appends to
/// a result's text, `content` to a result's content list, whose items are `{text}` or
/// any other item (kept as it is).
fn ride_vectors() -> Value {
    use cortexkit_role_compaction::rides::{append, append_to_content, ContentItem, Ride};
    let (_, file) = cortexkit_role_llm_runner::vectors::FILES
        .iter()
        .find(|(name, _)| *name == "result-rides.json")
        .expect("llm-runner ships its ride vectors");
    let vectors: Value = serde_json::from_str(file).unwrap();
    let rides = |case: &Value| -> Vec<Ride> {
        case["rides"]
            .as_array()
            .unwrap()
            .iter()
            .map(|text| Ride::new("send", "sender", "call", text.as_str().unwrap()))
            .collect()
    };
    let item = |value: &Value| match value["text"].as_str() {
        Some(text) => ContentItem::Text(text.to_owned()),
        None => ContentItem::Opaque(value.clone()),
    };
    let strings: Vec<Value> = vectors["strings"]
        .as_array()
        .unwrap()
        .iter()
        .map(|case| {
            let expected = append(case["output"].as_str().unwrap(), &rides(case));
            assert_eq!(expected, case["expected"], "{}", case["name"]);
            json!({"name": case["name"], "output": case["output"], "rides": case["rides"],
                   "expected": expected})
        })
        .collect();
    let content: Vec<Value> = vectors["content"]
        .as_array()
        .unwrap()
        .iter()
        .map(|case| {
            let mut items: Vec<ContentItem<Value>> =
                case["input"].as_array().unwrap().iter().map(item).collect();
            append_to_content(&mut items, &rides(case));
            let expected: Vec<Value> = items
                .into_iter()
                .map(|item| match item {
                    ContentItem::Text(text) => json!({"text": text}),
                    ContentItem::Opaque(value) => value,
                })
                .collect();
            assert_eq!(json!(expected), case["expected"], "{}", case["name"]);
            json!({"name": case["name"], "input": case["input"], "rides": case["rides"],
                   "expected": expected})
        })
        .collect();
    json!({
        "about": "The llm-runner contract's ride vectors (result-rides.json), with the bytes its shared rides helper gives for each: `strings` appends rides to a result's text, `content` to a result's content list of {text} and other items. Generated by neutral::plan::tests::the_render_vectors_are_what_the_library_renders; the OpenCode 2 plugin's and the Pi extension's ride code must give the same bytes for rides landed since rides record their forms.",
        "strings": strings,
        "content": content,
    })
}
