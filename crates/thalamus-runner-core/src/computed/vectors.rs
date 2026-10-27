//! Exercise the published tag vectors against our classification, numbering and edits.

use super::*;
use crate::compaction::{plan, Edit, Harness, Part, Plan, Transcript};
use serde_json::{json, Value};

fn file() -> Value {
    let bytes = cortexkit_role_llm_runner::vectors::FILES
        .iter()
        .find(|(name, _)| *name == "tags.json")
        .unwrap()
        .1;
    serde_json::from_str(bytes).unwrap()
}

fn cases<'a>(file: &'a Value, section: &str) -> &'a [Value] {
    file[section].as_array().unwrap().as_slice()
}

fn basis(checkpoint: u64) -> Basis {
    Basis::new(
        "vectors",
        "lineage",
        AnchorSource::Stored {
            checkpoint,
            cut: None,
        },
    )
}

fn counted(mid: &str, part: &str, kind: PartKind, at: u64) -> Counted {
    Counted {
        id: PartRef::new(mid, part),
        digest: format!("{mid}:{part}"),
        kind,
        rendered_at: at,
    }
}

fn blocks(content: &Value) -> Vec<tags::ToolResultBlock<'_>> {
    use tags::ToolResultBlock;
    if let Some(text) = content.as_str() {
        return vec![ToolResultBlock::Text(text)];
    }
    content
        .as_array()
        .into_iter()
        .flatten()
        .map(|block| match block["type"].as_str().unwrap() {
            "text" => ToolResultBlock::Text(block["text"].as_str().unwrap()),
            "image" => ToolResultBlock::Image,
            _ => ToolResultBlock::Media,
        })
        .collect()
}

struct Host(Content);
impl Harness for Host {
    fn is_signed_reasoning(&self, _: &Part) -> bool {
        false
    }
    fn content(&self, _: &Transcript, _: &Part) -> Content {
        self.0.clone()
    }
    fn tool_pair_split(&self, _: &[Transcript], _: &Plan) -> bool {
        false
    }
}

fn edits(content: Content, numbering: &Numbering) -> Vec<Edit> {
    let mut plan = Plan::default();
    let entry = Transcript {
        ordinal: 0,
        mid: "result".into(),
        role: "tool".into(),
        completed_turn: true,
        keep_signed: false,
        tag_rendered: false,
        parts: vec![Part {
            key: "0".into(),
            bytes: String::new(),
        }],
    };
    plan::append_tags(
        &mut plan,
        &plan::Index::new(&Plan::default()),
        &[entry],
        Some(numbering),
        &Host(content),
        &mut Default::default(),
    )
    .unwrap();
    plan.edits.iter().cloned().collect()
}

#[test]
fn every_tool_result_vector_runs_through_computed_tag_edits() {
    let file = file();
    for case in cases(&file, "tool_results") {
        let blocks = blocks(&case["result"]["content"]);
        let content = tool_result(&blocks);
        let classified = classify(content.clone(), writer(false));
        assert_eq!(json!(classified.kind), case["kind"], "{}", case["name"]);
        let carrier = tags::numbered_block_index(&blocks);
        assert_eq!(json!(carrier), case["numbered_block"], "{}", case["name"]);
        let stream = [
            counted("result", "0", classified.kind, 0),
            counted("after", "0", PartKind::AssistantText, 1),
        ];
        let numbering = Numbering::compute(basis(40), &stream).unwrap();
        assert_eq!(
            json!([
                numbering.number_of("result", "0"),
                numbering.number_of("after", "0")
            ]),
            case["numbers"],
            "{}",
            case["name"]
        );
        let mut rendered = case["result"]["content"]
            .as_array()
            .cloned()
            .unwrap_or_default();
        for edit in edits(content, &numbering) {
            match edit {
                Edit::PrependTag { text, .. } => {
                    let index = carrier.unwrap();
                    rendered[index]["text"] = json!(format!(
                        "{text}{}",
                        rendered[index]["text"].as_str().unwrap()
                    ));
                }
                Edit::ReplaceText { text, .. } => {
                    if let Some(index) = carrier {
                        rendered[index]["text"] = json!(text);
                    } else {
                        rendered.insert(0, json!({"type":"text", "text":text}));
                    }
                }
                edit => panic!("unexpected tag edit: {edit:?}"),
            }
        }
        assert_eq!(json!(rendered), case["rendered_blocks"], "{}", case["name"]);
    }
    println!(
        "checked {} whole-tool-result vectors",
        cases(&file, "tool_results").len()
    );
}

fn read_numbering(file: &Value) -> Numbering {
    let mut stream = Vec::new();
    for case in cases(file, "read_entries") {
        let entry = &case["entry"];
        let message = &entry["message"];
        let role = message["role"].as_str().unwrap();
        let text = |text: &str| match role {
            "assistant" => Content::AssistantText(text.into()),
            "system" => Content::Other(PartKind::TurnSystem),
            _ => Content::UserText(text.into()),
        };
        let contents = if role == "tool" {
            vec![tool_result(&blocks(&message["content"]))]
        } else if let Some(parts) = message["parts"].as_array() {
            parts
                .iter()
                .map(|part| match part["type"].as_str().unwrap() {
                    "text" => text(part["text"].as_str().unwrap()),
                    "reasoning" => Content::Other(PartKind::Reasoning),
                    "tool_call" => Content::Other(PartKind::ToolCall),
                    "image" => Content::Other(PartKind::UserAttachment),
                    kind => panic!("unhandled read vector part {kind}"),
                })
                .collect()
        } else {
            vec![text(message["text"].as_str().unwrap())]
        };
        for (index, content) in contents.into_iter().enumerate() {
            stream.push(counted(
                entry["mid"].as_str().unwrap(),
                &index.to_string(),
                classify(content, writer(true)).kind,
                stream.len() as u64,
            ));
        }
    }
    let numbering = Numbering::compute(basis(0), &stream).unwrap();
    for case in cases(file, "read_entries") {
        let entry = &case["entry"];
        let decoded: cortexkit_role_llm_runner::read::ReadMessage =
            serde_json::from_value(entry.clone()).unwrap();
        assert_eq!(serde_json::to_value(decoded).unwrap(), *entry);
        for tag in entry["tags"].as_array().unwrap() {
            assert_eq!(
                numbering
                    .number_of(
                        entry["mid"].as_str().unwrap(),
                        tag["part"].as_str().unwrap()
                    )
                    .and_then(tags::format_tag),
                tag["tag"].as_str().map(str::to_owned),
                "{}",
                case["name"]
            );
        }
    }
    numbering
}

#[test]
fn every_tag_interface_vector_is_checked() {
    use cortexkit_role_llm_runner::errors;
    use tags::{ResolveReply, ResolveRequest};
    let file = file();
    let sections: std::collections::BTreeSet<_> = file
        .as_object()
        .unwrap()
        .keys()
        .map(String::as_str)
        .collect();
    assert_eq!(
        sections,
        [
            "spellings",
            "read_entries",
            "resolve_requests",
            "refused_requests",
            "resolve_cases",
            "plans",
            "rendered_parts",
            "lineage",
            "dropped",
            "tool_results"
        ]
        .into_iter()
        .collect(),
        "handle new vector sections explicitly"
    );
    for case in file["spellings"]["valid"].as_array().unwrap() {
        let tag = case["tag"].as_str().unwrap();
        let number = case["number"].as_u64().unwrap();
        assert_eq!(crate::Tag::parse(tag).unwrap().number(), number);
        assert_eq!(crate::Tag::new(number).unwrap().to_string(), tag);
    }
    for tag in file["spellings"]["invalid"].as_array().unwrap() {
        assert!(crate::Tag::parse(tag.as_str().unwrap()).is_err(), "{tag}");
    }
    assert!(crate::Tag::new(0).is_err());
    for case in cases(&file, "resolve_requests") {
        let request: ResolveRequest = serde_json::from_value(case["request"].clone()).unwrap();
        assert_eq!(serde_json::to_value(request).unwrap(), case["request"]);
    }
    for case in cases(&file, "refused_requests") {
        let error = serde_json::from_value::<ResolveRequest>(case["request"].clone()).unwrap_err();
        assert!(
            error.to_string().contains(case["field"].as_str().unwrap()),
            "{case}: {error}"
        );
    }
    for case in cases(&file, "plans") {
        let declares: Vec<String> = serde_json::from_value(case["declares"].clone()).unwrap();
        let plan = case["plan"].as_object().unwrap();
        let result = tags::check_plan(plan, &declares).and_then(|()| tags::plan_render_tags(plan));
        if let Some(field) = case["refusal"]["detail"]["field"].as_str() {
            assert_eq!(result, Err(field), "{case}");
        } else {
            assert_eq!(result, Ok(case["render_tags"].as_bool().unwrap()), "{case}");
        }
    }
    let numbering = read_numbering(&file);
    for part in cases(&file, "lineage") {
        let number = crate::Tag::parse(part["tag"].as_str().unwrap())
            .unwrap()
            .number();
        assert_eq!(
            numbering.resolve(number).unwrap(),
            &PartRef::new(
                part["mid"].as_str().unwrap(),
                part["part"].as_str().unwrap()
            )
        );
    }
    for case in cases(&file, "resolve_cases") {
        let request: ResolveRequest = serde_json::from_value(case["request"].clone()).unwrap();
        let decided = request
            .number()
            .map_err(|field| (errors::INVALID_PARAMS, Some(json!({"field":field}))))
            .and_then(|number| {
                let id = numbering
                    .resolve(number)
                    .map_err(|_| (errors::UNKNOWN_TAG, None))?;
                let part = cases(&file, "lineage")
                    .iter()
                    .find(|part| part["mid"] == id.mid && part["part"] == id.part)
                    .unwrap();
                let content =
                    tags::slice(part["content"].as_str().unwrap(), request.range.as_ref())
                        .map_err(|field| (errors::INVALID_PARAMS, Some(json!({"field":field}))))?;
                let mut reply = ResolveReply::new(
                    &request.tag,
                    part["ordinal"].as_u64().unwrap(),
                    &id.mid,
                    &id.part,
                    content,
                );
                if let Some(range) = request.range {
                    reply = reply.with_range(range);
                }
                Ok(reply)
            });
        match decided {
            Ok(reply) => assert_eq!(
                serde_json::to_value(reply).unwrap(),
                case["reply"],
                "{case}"
            ),
            Err((code, detail)) => {
                assert_eq!(case["refusal"]["code"], code, "{case}");
                assert_eq!(case["refusal"].get("detail"), detail.as_ref(), "{case}");
            }
        }
    }
    println!(
        "checked all tag spellings, 12 read entries, resolve requests/cases, lineage and plans"
    );
}

#[test]
fn every_rendered_part_vector_runs_through_computed_tag_edits() {
    let file = file();
    for case in cases(&file, "rendered_parts") {
        let kind: PartKind = serde_json::from_value(case["kind"].clone()).unwrap();
        let text = case["text"].as_str().unwrap();
        let content = match kind {
            PartKind::UserText => Content::UserText(text.into()),
            PartKind::AssistantText => Content::AssistantText(text.into()),
            PartKind::ToolResultText => tool_result(&[tags::ToolResultBlock::Text(text)]),
            PartKind::ToolResultImageOnly => tool_result(&[tags::ToolResultBlock::Image]),
            PartKind::ToolResultMediaOnly => tool_result(&[tags::ToolResultBlock::Media]),
            kind => Content::Other(kind),
        };
        let classified = classify(content.clone(), writer(false));
        assert_eq!(classified.kind, kind, "{case}");
        let number = case["number"].as_u64();
        let numbering = Numbering::compute(
            basis(number.unwrap_or(1) - 1),
            &[counted("result", "0", classified.kind, 0)],
        )
        .unwrap();
        assert_eq!(numbering.number_of("result", "0"), number, "{case}");
        let mut rendered = text.to_owned();
        for edit in edits(content, &numbering) {
            match edit {
                Edit::PrependTag { text, .. } => rendered.insert_str(0, &text),
                Edit::ReplaceText { text, .. } => rendered = text,
                edit => panic!("unexpected tag edit: {edit:?}"),
            }
        }
        assert_eq!(rendered, case["rendered"].as_str().unwrap(), "{case}");
    }
    for case in cases(&file, "dropped") {
        assert_eq!(
            tags::dropped_placeholder(case["number"].as_u64().unwrap()),
            case["rendered"]
        );
    }
    println!(
        "checked {} rendered-part vectors and {} dropped-part vectors",
        cases(&file, "rendered_parts").len(),
        cases(&file, "dropped").len()
    );
}
