use std::collections::BTreeSet;

use cortexkit_role_compaction::{part, read};
use cortexkit_role_llm_runner::{
    harness_move::{
        Approval, Attachment, Delivered, MediaRef, OpaqueAttachment, OpaquePart, ReasoningPart,
        ResultPart, ResultText, Signature,
    },
    tool_result_limit::ResultCut,
};

use super::*;

const SESSION: &str = "58c191a9-ec01-41cf-b8bc-19a4d5a5cc37";
const MODEL: &str = "target-model";
const CWD: &str = "/synthetic/target";
const LITERAL: &str = "  Grüße\r\n<part-tag id=\"42\"/>  ";
const ERROR: &str = "fehlgeschlagen\n[... 12 lines omitted ...]\n";

fn entry(ordinal: u64, role: Role, at: i64, parts: Vec<Part>) -> Entry {
    let mut entry = Entry::new(ordinal, format!("archive-mid-{ordinal}"), role, parts);
    entry.at_ms = Some(at);
    entry.run = Some("archive-run".into());
    entry
}

fn text(id: &str, body: &str) -> Part {
    Part::Text(TextPart::new(id.into(), body.into()))
}

fn tool(id: &str, status: ToolStatus, output: &str) -> ToolPart {
    let mut tool = ToolPart::new(
        id.into(),
        format!("provider-id-{id}"),
        format!("tool_{id}"),
        json!({"nested": [id, 3, null]}),
        status,
    );
    tool.output_format = Some(OutputFormat::Text);
    tool.output = Some(output.into());
    tool.output_bytes = Some(output.len() as u64);
    tool
}

fn call(tool: ToolPart) -> Part {
    Part::Tool(Box::new(tool))
}

fn owner(source_entry: u64, part_id: &str, is_result: bool) -> Origin {
    (source_entry, part_id.into(), is_result)
}

fn rows(entries: &[Entry], media: &BTreeMap<String, Vec<u8>>) -> Result<Vec<Row>, String> {
    encode(entries, SESSION, "target-route", MODEL, CWD, media)
}

fn uuid(id: &Value) -> &str {
    let id = id.as_str().unwrap();
    assert_eq!(Uuid::parse_str(id).unwrap().get_version_num(), 4);
    id
}

fn row_ids(rows: &[Row]) -> BTreeSet<&str> {
    let mut ids = BTreeSet::new();
    let mut parent = Value::Null;
    for (row, _) in rows {
        assert_eq!(row["parentUuid"], parent);
        assert!(ids.insert(uuid(&row["uuid"])));
        assert_eq!(row["sessionId"], SESSION);
        assert_eq!(row["cwd"], CWD);
        assert_eq!(row["version"], PINNED_VERSION);
        assert_eq!(row["isSidechain"], false);
        assert!(row.get("usage").is_none());
        if row["type"] == "user" {
            assert!(ids.insert(uuid(&row["promptId"])));
        } else if row["apiBlockIndex"] == 0 {
            let group = row["message"]["id"].as_str().unwrap();
            let fresh = group.strip_prefix("move_").unwrap();
            assert_eq!(Uuid::parse_str(fresh).unwrap().get_version_num(), 4);
            assert!(ids.insert(fresh));
        }
        parent = row["uuid"].clone();
    }
    ids
}

fn assert_assistant(row: &Value, group: &Value, index: usize, at: &str, stop: &str, block: Value) {
    assert_eq!(row.as_object().unwrap().len(), 10);
    assert_eq!(row["type"], "assistant");
    assert_eq!(row["apiBlockIndex"], index);
    assert_eq!(row["timestamp"], at);
    assert!(row.get("promptId").is_none());
    assert!(row.get("sourceToolAssistantUUID").is_none());
    assert_eq!(
        row["message"],
        json!({
            "id": group, "model": MODEL, "type": "message", "role": "assistant",
            "content": [block], "stop_reason": stop, "stop_sequence": null, "stop_details": null,
        })
    );
}

fn assert_user(row: &Value, at: &str, content: Value, result_owner: Option<&Value>) {
    assert_eq!(
        row.as_object().unwrap().len(),
        10 + usize::from(result_owner.is_some())
    );
    assert_eq!(row["type"], "user");
    assert!(row.get("apiBlockIndex").is_none());
    assert_eq!(row["timestamp"], at);
    assert_eq!(row["message"], json!({"role": "user", "content": content}));
    assert_eq!(row.get("sourceToolAssistantUUID"), result_owner);
}

#[test]
fn claude_active_rows_preserve_groups_result_layouts_and_origins() {
    let mut a = tool("A", ToolStatus::Completed, "ω\n  success ");
    let mut b = tool("B", ToolStatus::Error, ERROR);
    let mut inline_a = a.clone();
    inline_a.output = Some("different inline A".into());
    inline_a.output_bytes = None;
    a.set_result_slot(Some(ResultSlot::new(143, 1)));
    b.set_result_slot(Some(ResultSlot::new(143, 0)));
    b.cut = Some(ResultCut::new(12, 72));
    let mut literal = TextPart::new("T".into(), LITERAL.into());
    literal.host_written = true;
    let entries = [
        entry(5, Role::User, 0, vec![text("Q", "Question")]),
        entry(
            91,
            Role::Assistant,
            1001,
            vec![Part::Text(literal), call(a), call(b)],
        ),
        entry(143, Role::Tool, 2002, vec![]),
        entry(
            170,
            Role::Assistant,
            3003,
            vec![
                call(inline_a),
                call(tool("C", ToolStatus::Completed, "")),
                text("Z", "after the call"),
            ],
        ),
        entry(
            171,
            Role::Assistant,
            4004,
            vec![text("T", "one"), text("X", "two")],
        ),
        entry(175, Role::Assistant, 5005, vec![text("T", "three")]),
    ];
    let first = rows(&entries, &BTreeMap::new()).unwrap();
    let second = rows(&entries, &BTreeMap::new()).unwrap();
    assert!(row_ids(&first).is_disjoint(&row_ids(&second)));

    let expected_origins = [
        vec![owner(5, "Q", false)],
        vec![owner(91, "T", false)],
        vec![owner(91, "A", false)],
        vec![owner(91, "B", false)],
        vec![owner(91, "B", true), owner(91, "A", true)],
        vec![owner(170, "A", false)],
        vec![owner(170, "C", false)],
        vec![owner(170, "Z", false)],
        vec![owner(170, "A", true), owner(170, "C", true)],
        vec![owner(171, "T", false)],
        vec![owner(171, "X", false)],
        vec![owner(175, "T", false)],
    ];
    let tag_table = BTreeMap::from([
        ((5, "Q"), 7),
        ((91, "T"), 11),
        ((91, "A"), 20),
        ((91, "B"), 23),
        ((170, "A"), 31),
        ((170, "C"), 37),
        ((170, "Z"), 41),
        ((171, "T"), 47),
        ((171, "X"), 51),
        ((175, "T"), 55),
    ]);
    let expected_tags = [
        vec![7],
        vec![11],
        vec![20],
        vec![23],
        vec![23, 20],
        vec![31],
        vec![37],
        vec![41],
        vec![31, 37],
        vec![47],
        vec![51],
        vec![55],
    ];
    for encoded in [&first, &second] {
        let native: Vec<_> = encoded.iter().map(|(row, _)| row).collect();
        assert_eq!(
            encoded
                .iter()
                .map(|(_, origins)| origins.clone())
                .collect::<Vec<_>>(),
            expected_origins
        );
        assert_eq!(
            encoded
                .iter()
                .map(|(_, origins)| origins
                    .iter()
                    .map(|(entry, id, _)| tag_table[&(*entry, id.as_str())])
                    .collect::<Vec<_>>())
                .collect::<Vec<_>>(),
            expected_tags
        );
        assert_user(
            native[0],
            "1970-01-01T00:00:00Z",
            json!([{"type":"text","text":"Question"}]),
            None,
        );

        let group = &native[1]["message"]["id"];
        let literal = &native[1]["message"]["content"][0]["text"];
        assert_eq!(literal.as_str().unwrap().as_bytes(), LITERAL.as_bytes());
        assert_assistant(
            native[1],
            group,
            0,
            "1970-01-01T00:00:01.001Z",
            "tool_use",
            json!({"type":"text","text":LITERAL}),
        );
        for (index, alias, id) in [(2, "call_91_1", "A"), (3, "call_91_2", "B")] {
            assert_assistant(
                native[index],
                group,
                index - 1,
                "1970-01-01T00:00:01.001Z",
                "tool_use",
                json!({
                    "type":"tool_use", "id":alias, "name":format!("tool_{id}"), "input":{"nested":[id, 3, null]},
                }),
            );
        }
        assert_user(
            native[4],
            "1970-01-01T00:00:02.002Z",
            json!([
                {"type":"tool_result","tool_use_id":"call_91_2","content":ERROR,"is_error":true},
                {"type":"tool_result","tool_use_id":"call_91_1","content":"ω\n  success "},
            ]),
            Some(&native[3]["uuid"]),
        );

        let group = &native[5]["message"]["id"];
        for (index, alias, id) in [(5, "call_170_0", "A"), (6, "call_170_1", "C")] {
            assert_assistant(
                native[index],
                group,
                index - 5,
                "1970-01-01T00:00:03.003Z",
                "tool_use",
                json!({
                    "type":"tool_use", "id":alias, "name":format!("tool_{id}"), "input":{"nested":[id, 3, null]},
                }),
            );
        }
        assert_assistant(
            native[7],
            group,
            2,
            "1970-01-01T00:00:03.003Z",
            "tool_use",
            json!({"type":"text","text":"after the call"}),
        );
        assert_user(
            native[8],
            "1970-01-01T00:00:03.003Z",
            json!([
                {"type":"tool_result","tool_use_id":"call_170_0","content":"different inline A"},
                {"type":"tool_result","tool_use_id":"call_170_1","content":""},
            ]),
            Some(&native[6]["uuid"]),
        );

        let group = &native[9]["message"]["id"];
        assert_assistant(
            native[9],
            group,
            0,
            "1970-01-01T00:00:04.004Z",
            "end_turn",
            json!({"type":"text","text":"one"}),
        );
        assert_assistant(
            native[10],
            group,
            1,
            "1970-01-01T00:00:04.004Z",
            "end_turn",
            json!({"type":"text","text":"two"}),
        );
        assert_assistant(
            native[11],
            &native[11]["message"]["id"],
            0,
            "1970-01-01T00:00:05.005Z",
            "end_turn",
            json!({"type":"text","text":"three"}),
        );
    }

    assert_neutral_tools(&first);
}

fn neutral_entries(rows: &[Row]) -> Vec<read::Entry> {
    // The neutral reader consumes served messages, not the per-block journal rows.
    let mut transcript: Vec<Value> = Vec::new();
    for (row, _) in rows {
        let message = &row["message"];
        let role = &message["role"];
        let id = if role == "assistant" {
            &message["id"]
        } else {
            &row["uuid"]
        };
        if let Some(previous) = transcript
            .last_mut()
            .filter(|previous| previous["id"] == *id)
        {
            previous["message"]["content"]
                .as_array_mut()
                .unwrap()
                .extend(message["content"].as_array().unwrap().iter().cloned());
        } else {
            let at = async_nats::datetime::parse_rfc3339(row["timestamp"].as_str().unwrap())
                .unwrap()
                .unix_timestamp_nanos()
                / 1_000_000;
            transcript.push(json!({
                "type": "message", "role": role, "id": id, "message": message,
                "time": {"created": u64::try_from(at).unwrap()},
            }));
        }
    }
    crate::neutral::claude_code::entries(&transcript, 1, &Default::default()).unwrap()
}

fn assert_neutral_tools(rows: &[Row]) {
    let decoded = neutral_entries(rows);
    assert_eq!(
        decoded
            .iter()
            .map(|entry| entry.written_at)
            .collect::<Vec<_>>(),
        [0, 1001, 2002, 3003, 3003, 4004, 5005]
    );
    assert_eq!(
        decoded
            .iter()
            .map(|entry| entry.parts.len())
            .collect::<Vec<_>>(),
        [1, 3, 0, 3, 0, 2, 1]
    );
    assert_eq!(decoded[1].role, read::Role::Assistant);
    assert_eq!(decoded[2].role, read::Role::User);
    assert_eq!(decoded[3].role, read::Role::Assistant);
    assert_eq!(decoded[4].role, read::Role::User);
    for (entry, index, alias, id, status, output) in [
        (
            1,
            1,
            "call_91_1",
            "A",
            part::ToolStatus::Completed,
            "ω\n  success ",
        ),
        (1, 2, "call_91_2", "B", part::ToolStatus::Error, ERROR),
        (
            3,
            0,
            "call_170_0",
            "A",
            part::ToolStatus::Completed,
            "different inline A",
        ),
        (3, 1, "call_170_1", "C", part::ToolStatus::Completed, ""),
    ] {
        let part::PartBody::Tool(tool) = &decoded[entry].parts[index].body else {
            panic!("expected a call at entry {entry}, part {index}");
        };
        assert_eq!(tool.call_id, alias);
        assert_eq!(tool.name, format!("tool_{id}"));
        assert_eq!(tool.input, json!({"nested":[id, 3, null]}));
        assert_eq!(tool.status, status);
        assert_eq!(tool.output.as_deref(), Some(output));
    }
    assert!(
        matches!(&decoded[3].parts[2].body, part::PartBody::Text { text } if text.as_bytes() == b"after the call")
    );
}

const PNG: &str =
    "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAIAAACQd1PeAAAADElEQVR4nGP4z8AAAAMBAQDJ/pLvAAAAAElFTkSuQmCC";
const PNG_SHA256: &str = "b1ff9c8ea3a780bad09b346c423d2d0e46815926879b18e841d928376a946640";
const MEDIA_REF: &str = "some/unused/path.png";

fn png() -> (Vec<u8>, FilePart) {
    let part = FilePart::new(
        "P".into(),
        MediaRef::new(MEDIA_REF.into(), "image/png".into(), 69, PNG_SHA256.into()),
    );
    (STANDARD.decode(PNG).unwrap(), part)
}

#[test]
fn claude_active_rows_preserve_png_bytes_and_user_block_order() {
    let (bytes, mut image) = png();
    image.name = Some("archive filename.png".into());
    let entries = [
        entry(
            1,
            Role::User,
            951_782_400_123,
            vec![
                text("Q", LITERAL),
                Part::File(image.clone()),
                text("R", "above"),
            ],
        ),
        entry(12, Role::User, 253_402_300_799_999, vec![Part::File(image)]),
    ];
    let encoded = rows(
        &entries,
        &BTreeMap::from([(MEDIA_REF.into(), bytes.clone())]),
    )
    .unwrap();
    row_ids(&encoded);
    let expected_image =
        json!({"type":"image","source":{"type":"base64","media_type":"image/png","data":PNG}});
    let [(mixed, mixed_origins), (alone, alone_origins)] = encoded.as_slice() else {
        panic!("expected a mixed user row and an image-only user row");
    };
    assert_user(
        mixed,
        "2000-02-29T00:00:00.123Z",
        json!([
            {"type":"text","text":LITERAL}, expected_image, {"type":"text","text":"above"},
        ]),
        None,
    );
    assert_user(
        alone,
        "9999-12-31T23:59:59.999Z",
        json!([expected_image]),
        None,
    );
    assert_eq!(
        mixed_origins,
        &[
            owner(1, "Q", false),
            owner(1, "P", false),
            owner(1, "R", false)
        ]
    );
    assert_eq!(alone_origins, &[owner(12, "P", false)]);
    let data = alone["message"]["content"][0]["source"]["data"]
        .as_str()
        .unwrap();
    assert_eq!(STANDARD.decode(data).unwrap(), bytes);

    let decoded = neutral_entries(&encoded);
    assert_eq!(decoded.len(), 2);
    assert_eq!(decoded[0].parts.len(), 3);
    assert_eq!(decoded[1].parts.len(), 1);
    assert!(
        matches!(&decoded[0].parts[0].body, part::PartBody::Text { text } if text.as_bytes() == LITERAL.as_bytes())
    );
    for (entry, index) in [(0, 1), (1, 0)] {
        assert!(
            matches!(&decoded[entry].parts[index].body, part::PartBody::File(file) if file.mime == "image/png")
        );
    }
}

#[test]
fn claude_active_rows_refuse_missing_mislabeled_or_corrupted_pngs() {
    let (bytes, image) = png();
    let rejects = |label: &str, file: FilePart, media_bytes: Option<Vec<u8>>| {
        let entries = [entry(1, Role::User, 0, vec![Part::File(file)])];
        let media = media_bytes
            .map(|bytes| (MEDIA_REF.into(), bytes))
            .into_iter()
            .collect();
        assert!(rows(&entries, &media).is_err(), "accepted {label}");
    };
    rejects("missing reference", image.clone(), None);
    let mut wrong_size = image.clone();
    wrong_size.bytes += 1;
    rejects("wrong size", wrong_size, Some(bytes.clone()));
    let mut wrong_hash = image.clone();
    wrong_hash.sha256 = "0".repeat(64);
    rejects("wrong hash", wrong_hash, Some(bytes.clone()));
    let mut wrong_mime = image.clone();
    wrong_mime.mime = "image/jpeg".into();
    rejects("wrong MIME", wrong_mime, Some(bytes.clone()));
    let mut reasoning = image.clone();
    reasoning.reasoning = true;
    rejects("reasoning image", reasoning, Some(bytes.clone()));

    let mut wrong_signature = bytes.clone();
    wrong_signature[0] = 0;
    let mut wrong_ihdr = bytes.clone();
    wrong_ihdr[12] = b'X';
    for (label, altered) in [
        ("wrong PNG signature", wrong_signature),
        ("wrong IHDR", wrong_ihdr),
        ("short PNG", bytes[..23].to_vec()),
    ] {
        let mut file = image.clone();
        file.bytes = altered.len() as u64;
        file.sha256 = format!("{:x}", Sha256::digest(&altered));
        rejects(label, file, Some(altered));
    }
}

fn assert_rejected(label: &str, entries: &[Entry]) {
    assert!(rows(entries, &BTreeMap::new()).is_err(), "accepted {label}");
}

#[test]
fn claude_active_rows_refuse_invalid_result_slots_and_carriers() {
    let indexed = |slots: [(Option<u64>, Option<u64>); 2]| {
        let parts = ["A", "B"]
            .into_iter()
            .zip(slots)
            .map(|(id, (entry, index))| {
                let mut tool = tool(id, ToolStatus::Completed, "ok");
                tool.result_entry = entry;
                tool.result_index = index;
                call(tool)
            })
            .collect();
        entry(91, Role::Assistant, 1001, parts)
    };
    let next = |index| (Some(143), Some(index));
    let carrier = entry(143, Role::Tool, 2002, vec![]);
    for (label, slots) in [
        ("mixed indexed/inline calls", [next(0), (None, None)]),
        ("mixed inline/indexed calls", [(None, None), next(1)]),
        ("missing index", [next(0), (Some(143), None)]),
        ("missing result entry", [next(0), (None, Some(1))]),
        ("duplicate slot", [next(0), next(0)]),
        ("gapped slots", [next(1), next(2)]),
        ("out-of-range slot", [next(0), next(u64::MAX)]),
        ("different carriers", [next(0), (Some(144), Some(1))]),
    ] {
        assert_rejected(label, &[indexed(slots), carrier.clone()]);
    }
    let calls = indexed([next(0), next(1)]);
    let mut invalid_carriers = [
        ("wrong carrier source ordinal", carrier.clone()),
        ("wrong carrier role", carrier.clone()),
        ("carrier with a part", carrier.clone()),
        ("missing carrier time", carrier.clone()),
        ("negative carrier time", carrier.clone()),
        ("unrepresentable carrier time", carrier.clone()),
        ("empty carrier source ID", carrier.clone()),
    ];
    invalid_carriers[0].1.source_entry = 144;
    invalid_carriers[1].1.role = Role::User;
    invalid_carriers[2].1.parts.push(text("T", "unexpected"));
    invalid_carriers[3].1.at_ms = None;
    invalid_carriers[4].1.at_ms = Some(-1);
    invalid_carriers[5].1.at_ms = Some(i64::MAX);
    invalid_carriers[6].1.source_mid.clear();
    for (label, invalid) in invalid_carriers {
        assert_rejected(label, &[calls.clone(), invalid]);
    }
    assert_rejected("missing carrier", std::slice::from_ref(&calls));
    let intervening = entry(142, Role::User, 1600, vec![text("T", "intervening")]);
    assert_rejected(
        "nonadjacent carrier",
        &[calls, intervening, carrier.clone()],
    );
    assert_rejected("orphan carrier", std::slice::from_ref(&carrier));
    let inline = indexed([(None, None), (None, None)]);
    assert_rejected("carrier after inline results", &[inline, carrier]);
}

#[test]
fn claude_active_rows_refuse_invalid_entry_metadata_and_parts() {
    let preceding = entry(87, Role::User, 0, vec![text("Q", "valid prefix")]);
    let first = entry(91, Role::Assistant, 1001, vec![text("T", "text")]);
    for (label, mutate) in [
        (
            "empty source ID",
            (|e: &mut Entry| e.source_mid.clear()) as fn(&mut Entry),
        ),
        ("missing time", |e| e.at_ms = None),
        ("negative time", |e| e.at_ms = Some(-1)),
        ("unrepresentable time", |e| {
            e.at_ms = Some(253_402_300_800_000)
        }),
        ("empty assistant entry", |e| e.parts.clear()),
        ("duplicate part ID", |e| {
            e.parts.push(text("T", "different text"))
        }),
        ("decreasing ordinal", |e| e.source_entry = 86),
        ("repeated ordinal", |e| e.source_entry = 87),
        ("system role", |e| e.role = Role::System),
    ] {
        let mut invalid = first.clone();
        mutate(&mut invalid);
        assert_rejected(label, &[preceding.clone(), invalid]);
    }
    let (_, image) = png();
    for (label, role, parts) in [
        ("empty user entry", Role::User, vec![]),
        ("empty user text", Role::User, vec![text("T", "")]),
        ("empty assistant text", Role::Assistant, vec![text("T", "")]),
        (
            "user tool use",
            Role::User,
            vec![call(tool("A", ToolStatus::Completed, "ok"))],
        ),
        ("assistant image", Role::Assistant, vec![Part::File(image)]),
        (
            "reasoning part",
            Role::Assistant,
            vec![Part::Reasoning(ReasoningPart::new("T".into()))],
        ),
        (
            "opaque part",
            Role::User,
            vec![Part::Opaque(OpaquePart::new(
                "T".into(),
                "unknown.kind".into(),
            ))],
        ),
    ] {
        assert_rejected(label, &[preceding.clone(), entry(91, role, 1001, parts)]);
    }
    for (label, mutate) in [
        (
            "omitted text",
            (|part: &mut TextPart| part.omitted = true) as fn(&mut TextPart),
        ),
        ("encrypted text", |part| part.seal = Seal::Encrypted),
        ("signed seal", |part| part.seal = Seal::Signed),
        ("signature without seal", |part| {
            part.signature = Some(Signature::new(
                "provider".into(),
                "model".into(),
                "YQ==".into(),
            ))
        }),
    ] {
        let mut part = TextPart::new("T".into(), "source text".into());
        mutate(&mut part);
        assert_rejected(
            label,
            &[
                preceding.clone(),
                entry(91, Role::Assistant, 1001, vec![Part::Text(part)]),
            ],
        );
    }
}

#[test]
fn claude_active_rows_refuse_nonportable_tool_results() {
    for (label, mutate) in [
        (
            "running tool",
            (|tool: &mut ToolPart| tool.status = ToolStatus::Running) as fn(&mut ToolPart),
        ),
        ("denied tool", |tool| tool.status = ToolStatus::Denied),
        ("provider execution", |tool| tool.provider_executed = true),
        ("approval", |tool| tool.approval = Some(Approval::new(true))),
        ("delivered send", |tool| {
            tool.delivered
                .push(Delivered::new("sender".into(), "text".into()))
        }),
        ("missing output", |tool| tool.output = None),
        ("missing format", |tool| tool.output_format = None),
        ("non-text format", |tool| {
            tool.output_format = Some(OutputFormat::Json)
        }),
        ("character count instead of byte count", |tool| {
            tool.output_bytes = Some(1)
        }),
        ("text-only output parts", |tool| {
            tool.output_parts = Some(vec![ResultPart::Text(ResultText::new("λ".into()))])
        }),
        ("present empty output parts", |tool| {
            tool.output_parts = Some(vec![])
        }),
        ("attachment", |tool| {
            tool.attachments = Some(vec![Attachment::Opaque(OpaqueAttachment::new(
                "file".into(),
                "kind".into(),
            ))])
        }),
        ("present empty attachments", |tool| {
            tool.attachments = Some(vec![])
        }),
        ("omitted tool", |tool| tool.omitted = true),
    ] {
        let mut tool = tool("A", ToolStatus::Completed, "λ");
        mutate(&mut tool);
        assert_rejected(label, &[entry(91, Role::Assistant, 1001, vec![call(tool)])]);
    }
}
