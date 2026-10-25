//! Generate the shim's expected OpenCode tag vectors using the module's OpenCode adapter.

use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use thalamus_runner_core::computed::{self, AnchorSource, Basis, Numbering};

use super::{content, exposed, marker, NumberingStream};

const VECTOR_PATH: &str = "../../opencode-plugin/thalamus/test/vectors/opencode-tags.json";

fn message(mid: &str, role: &str, parts: Value) -> Value {
    json!({"info": {"id": mid, "role": role}, "parts": parts})
}

fn text(id: &str, text: &str) -> Value {
    json!({"id": id, "type": "text", "text": text})
}

fn case(name: &str, checkpoint: u64, cut: Option<&str>, rows: Vec<(Value, bool)>) -> Value {
    let mut stream = NumberingStream::default();
    for (message, rendered) in &rows {
        if !marker(message) {
            stream.push(message, *rendered);
        }
    }
    let numbering = Numbering::compute(
        Basis::new(
            "vectors",
            "lineage",
            AnchorSource::Stored {
                checkpoint,
                cut: cut.map(str::to_owned),
            },
        ),
        &stream.parts,
    )
    .unwrap();
    let numbers: Vec<_> = stream
        .parts
        .iter()
        .map(|part| numbering.number_of(&part.id.mid, &part.id.part))
        .collect();
    let exposed: Vec<_> = rows
        .iter()
        .map(|(message, rendered)| {
            // Exercise classification as well as the module's whole-message
            // exposure path, so counting and visible text cannot drift apart.
            let shown = exposed(message, *rendered).unwrap_or_else(|| message.clone());
            let role = message["info"]["role"].as_str().unwrap();
            for (index, part) in message["parts"].as_array().unwrap().iter().enumerate() {
                let classified =
                    computed::classify(content(role, part), computed::writer(*rendered));
                if part["type"] == "text" {
                    assert_eq!(
                        classified.exposed.as_deref().unwrap(),
                        shown["parts"][index]["text"].as_str().unwrap()
                    );
                }
            }
            shown
        })
        .collect();
    json!({
        "name": name,
        "checkpoint": checkpoint,
        "cut_mid": cut,
        "messages": rows.iter().map(|(row, _)| row).collect::<Vec<_>>(),
        "tag_rendered": rows.iter().map(|(_, rendered)| rendered).collect::<Vec<_>>(),
        "expected": {"numbers": numbers, "exposed": exposed},
    })
}

fn opencode_tag_vectors() -> Vec<Value> {
    let mut cases = vec![
        case(
            "plain_text",
            0,
            None,
            vec![
                (
                    message("u1", "user", json!([text("p1", "hello\n雪 \"quoted\"")])),
                    false,
                ),
                (
                    message(
                        "a1",
                        "assistant",
                        json!([text("p2", "reply"), text("p3", "next")]),
                    ),
                    false,
                ),
            ],
        ),
        case(
            "tool_text_and_image_only",
            0,
            None,
            vec![(
                message(
                    "a1",
                    "assistant",
                    json!([
                        {"id": "t1", "type": "tool", "callID": "call1", "state": {
                            "status": "completed", "output": "§99§ raw tool output", "attachments": [{"mime": "image/png"}]
                        }},
                        {"id": "t2", "type": "tool", "state": {
                            "status": "completed", "output": "", "attachments": [{"mime": "image/png"}, {"mime": "image/jpeg"}]
                        }},
                        {"id": "t3", "type": "tool", "state": {
                            "status": "completed", "output": "", "attachments": [{"mime": "image/png"}, {"mime": "text/plain"}]
                        }},
                        {"id": "t4", "type": "tool", "state": {"status": "completed", "output": "", "attachments": []}},
                        {"id": "f1", "type": "file", "mime": "image/png", "url": "data:image/png;base64,AA=="}
                    ]),
                ),
                true,
            )],
        ),
        case(
            "tool_errors_and_unfinished_calls",
            0,
            None,
            vec![(
                message(
                    "a1",
                    "assistant",
                    json!([
                        {"id": "t1", "type": "tool", "state": {"status": "error", "error": "failed"}},
                        {"id": "t2", "type": "tool", "state": {"status": "error", "error": "", "metadata": {"interrupted": true, "output": "partial"}}},
                        {"id": "t3", "type": "tool", "state": {"status": "error", "error": "not exposed", "metadata": {"interrupted": true, "output": ""}}},
                        {"id": "t4", "type": "tool", "state": {"status": "pending", "input": {"text": "§9§"}}},
                        {"id": "t5", "type": "tool", "state": {"status": "running", "output": "not finished"}},
                        {"id": "t6", "type": "tool", "state": {"status": "error", "error": "fallback", "metadata": {"interrupted": true}}}
                    ]),
                ),
                true,
            )],
        ),
        case(
            "reasoning_and_signed_reasoning",
            0,
            None,
            vec![(
                message(
                    "a1",
                    "assistant",
                    json!([
                        {"id": "r1", "type": "reasoning", "text": "§99§ think"},
                        {"id": "r2", "type": "reasoning", "text": "§98§ signed", "metadata": {"anthropic": {"signature": "signed-by-provider"}}},
                        {"id": "r3", "type": "reasoning", "text": "", "metadata": {"openai": {"itemId": "encrypted"}}},
                        text("p1", "answer")
                    ]),
                ),
                true,
            )],
        ),
        case(
            "empty_exposed_text",
            0,
            None,
            vec![
                (
                    message(
                        "a1",
                        "assistant",
                        json!([
                            text("p1", ""),
                            text("p2", "§42§  §7\">§8§ \t"),
                            text("p3", "after")
                        ]),
                    ),
                    true,
                ),
                (
                    message(
                        "u1",
                        "user",
                        json!([
                            text("p4", ""),
                            text("p5", " "),
                            text("p6", "§99§ user content")
                        ]),
                    ),
                    true,
                ),
            ],
        ),
        case(
            "cut_inside_array",
            7,
            Some("cut"),
            vec![
                (
                    message("before", "user", json!([text("p0", "not numbered")])),
                    false,
                ),
                (
                    message(
                        "cut",
                        "user",
                        json!([text("p1", "included"), text("p2", "also included")]),
                    ),
                    false,
                ),
                (
                    message("after", "assistant", json!([text("p3", "later")])),
                    true,
                ),
            ],
        ),
        case(
            "retained_tail_older_than_marker",
            20,
            Some("msg_10_tail"),
            vec![
                (
                    message(
                        "msg_20_marker",
                        "user",
                        json!([{"id": "c", "type": "compaction", "tail_start_id": "msg_10_tail"}]),
                    ),
                    false,
                ),
                (
                    json!({"info": {"id": "msg_21_summary", "role": "assistant", "summary": true}, "parts": [text("s", "summary bookkeeping")]}),
                    false,
                ),
                (
                    message(
                        "msg_10_tail",
                        "user",
                        json!([text("p1", "retained before marker")]),
                    ),
                    false,
                ),
                (
                    message(
                        "msg_11_tail",
                        "assistant",
                        json!([text("p2", "retained answer")]),
                    ),
                    true,
                ),
                (
                    message("msg_22_new", "user", json!([text("p3", "newer")])),
                    false,
                ),
            ],
        ),
        case(
            "checkpoint_continues_old_highest",
            1234,
            None,
            vec![(
                message("u1", "user", json!([text("p1", "first after cut")])),
                false,
            )],
        ),
        case(
            "last_safe_integer",
            9_007_199_254_740_990,
            None,
            vec![(
                message(
                    "u1",
                    "user",
                    json!([text("p1", "last exactly representable number")]),
                ),
                false,
            )],
        ),
    ];

    cases.extend(cleaning_cases());
    for (name, output, attachments) in [
        (
            "tool_result_first_non_empty_text",
            "first\nlater",
            json!([{"mime":"image/png"},{"mime":"application/pdf"}]),
        ),
        (
            "tool_result_empty_text_ignored",
            "",
            json!([{"mime":"image/png"}]),
        ),
        (
            "tool_result_images_only",
            "",
            json!([{"mime":"image/png"},{"mime":"image/jpeg"}]),
        ),
        (
            "tool_result_other_media",
            "",
            json!([{"mime":"application/pdf"}]),
        ),
        ("tool_result_structured_only", "", json!([])),
    ] {
        let edits = super::tests::tool_result_tag_edits(json!(output), attachments.clone());
        let mut vector = case(
            name,
            0,
            None,
            vec![(
                message(
                    "a1",
                    "assistant",
                    json!([
                        {"id":"t1","type":"tool","state":{"status":"completed","output":output,"attachments":attachments,"metadata":{"structured":{"value":42}}}},
                        text("after", "after")
                    ]),
                ),
                true,
            )],
        );
        let mut rendered = vector["messages"].clone();
        for edit in &edits {
            use crate::bridge::shim::{Edit, Field};
            let (mid, part, text, field, prepend) = match edit {
                Edit::Prepend {
                    mid,
                    part,
                    text,
                    field,
                } => (mid, part, text, field, true),
                Edit::ReplaceText {
                    mid,
                    part,
                    text,
                    field,
                } => (mid, part, text, field, false),
                edit => panic!("unexpected tool-result tag edit: {edit:?}"),
            };
            let message = rendered
                .as_array_mut()
                .unwrap()
                .iter_mut()
                .find(|message| message["info"]["id"] == *mid)
                .unwrap();
            let part = &mut message["parts"][*part as usize];
            let target = match field {
                Field::Text => &mut part["text"],
                Field::Output => &mut part["state"]["output"],
            };
            *target = if prepend {
                json!(format!("{text}{}", target.as_str().unwrap()))
            } else {
                json!(text)
            };
        }
        vector["tag_edits"] = json!(edits);
        vector["expected"]["rendered"] = rendered;
        cases.push(vector);
    }
    cases
}

fn cleaning_cases() -> Vec<Value> {
    let raw = "§01§ \u{feff}§2§ 99 files §3§ and §4\">§5§ hybrids §6! done §7😀 ok §12.3 §123.4 §5.1 §8word stray§sigil\u{0085}";
    vec![
        case(
            "model_text_cleaned_when_producing_run_tagged",
            30,
            None,
            vec![(message("a1", "assistant", json!([text("p1", raw)])), true)],
        ),
        case(
            "model_text_kept_when_producing_run_untagged",
            30,
            None,
            vec![(message("a1", "assistant", json!([text("p1", raw)])), false)],
        ),
        case(
            "writer_flag_is_per_message",
            0,
            None,
            vec![
                (
                    message("a1", "assistant", json!([text("p1", "§42§")])),
                    true,
                ),
                (
                    message("a2", "assistant", json!([text("p2", "§42§")])),
                    false,
                ),
                (
                    message(
                        "a3",
                        "assistant",
                        json!([text("p3", "\u{feff} body \u{feff}")]),
                    ),
                    true,
                ),
                (
                    message("a4", "assistant", json!([text("p4", "body\u{0085}")])),
                    true,
                ),
            ],
        ),
    ]
}

#[test]
fn opencode_tag_vector_digest() {
    let vectors = opencode_tag_vectors();
    let mut bytes = serde_json::to_vec_pretty(&vectors).unwrap();
    bytes.push(b'\n');
    let digest = format!("{:x}", Sha256::digest(&bytes));
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join(VECTOR_PATH);
    if std::env::var_os("THALAMUS_UPDATE_OPENCODE_TAG_VECTORS").is_some() {
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path, &bytes).unwrap();
        println!(
            "generated {} OpenCode tag vectors; sha256={digest}",
            vectors.len()
        );
    }
    // Pin the generated bytes, not just the checked-in file: dropping a case
    // must fail even when a generator also rewrites the fixture to match.
    assert_eq!(
        digest, "09aba0ca6d820c492d688daf071e5f48ee53cba6c122191d829225f9e1174340",
        "generated vector coverage changed"
    );
    assert_eq!(
        bytes,
        std::fs::read(path).unwrap(),
        "regenerate OpenCode tag vectors"
    );
    println!(
        "checked {} generated OpenCode tag vectors and their digest",
        vectors.len()
    );
}
