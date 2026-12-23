use std::collections::BTreeMap;

use base64::{engine::general_purpose::STANDARD, Engine as _};
use cortexkit_role_compaction::{
    part::{PartBody, ToolStatus as NeutralStatus},
    read::Entry as NeutralEntry,
};
use cortexkit_role_llm_runner::{
    harness_move::{
        Approval, Attachment, Delivered, Entry, FilePart, MediaRef, OpaqueAttachment, OpaquePart,
        OutputFormat, Part, ReasoningPart, ResultPart, ResultText, Role, Seal, Signature, TextPart,
        ToolPart, ToolStatus,
    },
    tool_result_limit::ResultCut,
};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

use super::{encode, Origin, Row};

const PNG: &str =
    "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAIAAACQd1PeAAAADElEQVR4nGP4z8AAAAMBAQDJ/pLvAAAAAElFTkSuQmCC";
const PNG_SHA256: &str = "b1ff9c8ea3a780bad09b346c423d2d0e46815926879b18e841d928376a946640";
const MEDIA_REF: &str = "fixture/inline.png";
const SESSION: &str = "target-session";
const MODEL: &str = "target-model";
const CWD: &str = "/target-workdir";

fn entry(source: u64, at: i64, role: Role, parts: Vec<Part>) -> Entry {
    let mut entry = Entry::new(source, format!("archive-message-{source}"), role, parts);
    entry.at_ms = Some(at);
    entry.run = Some("archive-run".into());
    entry
}

fn text(id: &str, body: &str) -> Part {
    Part::Text(TextPart::new(id.into(), body.into()))
}

fn tool(id: &str, name: &str, args: Value, status: ToolStatus, output: &str) -> ToolPart {
    let mut call = ToolPart::new(
        id.into(),
        format!("provider-call-{id}"),
        name.into(),
        args,
        status,
    );
    call.output = Some(output.into());
    call.output_format = Some(OutputFormat::Text);
    call.output_bytes = Some(output.len() as u64);
    call
}

fn tool_part(tool: ToolPart) -> Part {
    Part::Tool(Box::new(tool))
}

fn indexed(mut tool: ToolPart, slot: u64) -> ToolPart {
    tool.result_entry = Some(143);
    tool.result_index = Some(slot);
    tool
}

fn origin(owner: u64, part: &str, result: bool) -> Origin {
    (owner, part.into(), result)
}

fn zero_usage() -> Value {
    json!({
        "input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0, "totalTokens": 0,
        "cost": {"input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0, "total": 0},
    })
}

fn neutral_rows(rows: &[Row]) -> Vec<NeutralEntry> {
    let served: Vec<_> = rows
        .iter()
        .enumerate()
        .map(|(index, (message, _))| {
            let ms = message["timestamp"].as_i64().unwrap();
            assert!((0..60_000).contains(&ms));
            json!({
                "type": "message", "id": format!("served-{index}"),
                "parentId": index.checked_sub(1).map(|p| format!("served-{p}")),
                "timestamp": format!("1970-01-01T00:00:{:02}.{:03}Z", ms / 1_000, ms % 1_000),
                "message": message,
            })
        })
        .collect();
    crate::neutral::pi::entries(&served, 1, &crate::neutral::Known::default()).unwrap()
}

#[test]
fn encodes_indexed_and_inline_results_with_stable_origins() {
    let mark = '\u{a7}';
    let literal = format!("{mark}33{mark} Checking it.\r\n  Not a tag: {mark}34{mark}");
    let Part::Text(mut t) = text("T", &literal) else {
        unreachable!()
    };
    t.host_written = true;
    let first = "first output α \r\n";
    let failure =
        "File not found.\n\n[The runner cut this result: 2 more lines (42 bytes) were left out.]";
    let mut b = tool(
        "B",
        "read",
        json!({"path":"missing"}),
        ToolStatus::Error,
        failure,
    );
    b.cut = Some(ResultCut::new(2, 42));
    let entries = [
        entry(42, 70, Role::User, vec![text("Q", "Question\r\n")]),
        entry(
            91,
            1001,
            Role::Assistant,
            vec![
                Part::Text(t),
                tool_part(indexed(
                    tool(
                        "A",
                        "lookup",
                        json!({"key":"old", "flags":[true,null]}),
                        ToolStatus::Completed,
                        first,
                    ),
                    1,
                )),
                tool_part(indexed(b, 0)),
            ],
        ),
        entry(143, 2002, Role::Tool, vec![]),
        entry(
            170,
            3003,
            Role::Assistant,
            vec![
                tool_part(tool(
                    "A",
                    "lookup",
                    json!({"key":"new"}),
                    ToolStatus::Completed,
                    "later output",
                )),
                tool_part(tool("C", "list", json!({}), ToolStatus::Completed, "")),
            ],
        ),
    ];
    let rows = encode(&entries, SESSION, "anthropic", MODEL, CWD, &BTreeMap::new()).unwrap();
    assert_eq!(
        rows,
        vec![
            (
                json!({"role":"user", "timestamp":70, "content":[{"type":"text", "text":"Question\r\n"}]}),
                vec![origin(42, "Q", false)]
            ),
            (
                json!({
                    "role":"assistant", "timestamp":1001, "provider":"anthropic", "model":MODEL,
                    "api":"anthropic-messages", "stopReason":"toolUse", "usage":zero_usage(),
                    "content":[
                        {"type":"text", "text":literal},
                        {"type":"toolCall", "id":"call_91_1", "name":"lookup", "arguments":{"key":"old", "flags":[true,null]}},
                        {"type":"toolCall", "id":"call_91_2", "name":"read", "arguments":{"path":"missing"}},
                    ],
                }),
                vec![
                    origin(91, "T", false),
                    origin(91, "A", false),
                    origin(91, "B", false)
                ]
            ),
            (
                json!({"role":"toolResult", "timestamp":2002, "toolCallId":"call_91_2", "toolName":"read", "isError":true, "content":[{"type":"text", "text":failure}]}),
                vec![origin(91, "B", true)]
            ),
            (
                json!({"role":"toolResult", "timestamp":2002, "toolCallId":"call_91_1", "toolName":"lookup", "isError":false, "content":[{"type":"text", "text":first}]}),
                vec![origin(91, "A", true)]
            ),
            (
                json!({
                    "role":"assistant", "timestamp":3003, "provider":"anthropic", "model":MODEL,
                    "api":"anthropic-messages", "stopReason":"toolUse", "usage":zero_usage(),
                    "content":[
                        {"type":"toolCall", "id":"call_170_0", "name":"lookup", "arguments":{"key":"new"}},
                        {"type":"toolCall", "id":"call_170_1", "name":"list", "arguments":{}},
                    ],
                }),
                vec![origin(170, "A", false), origin(170, "C", false)]
            ),
            (
                json!({"role":"toolResult", "timestamp":3003, "toolCallId":"call_170_0", "toolName":"lookup", "isError":false, "content":[{"type":"text", "text":"later output"}]}),
                vec![origin(170, "A", true)]
            ),
            (
                json!({"role":"toolResult", "timestamp":3003, "toolCallId":"call_170_1", "toolName":"list", "isError":false, "content":[{"type":"text", "text":""}]}),
                vec![origin(170, "C", true)]
            ),
        ]
    );
    assert_eq!(
        rows[1].0["content"][0]["text"].as_str().unwrap().as_bytes(),
        literal.as_bytes()
    );
    assert_eq!(
        rows[2].0["content"][0]["text"].as_str().unwrap().as_bytes(),
        failure.as_bytes()
    );
    assert_eq!(
        rows,
        encode(&entries, SESSION, "anthropic", MODEL, CWD, &BTreeMap::new()).unwrap()
    );

    let tags = BTreeMap::from([
        ((42, "Q"), "external:q"),
        ((91, "T"), "external:t"),
        ((91, "A"), "external:a1"),
        ((91, "B"), "external:b"),
        ((170, "A"), "external:a2"),
        ((170, "C"), "external:c"),
    ]);
    let resolved: Vec<_> = rows
        .iter()
        .map(|(message, origins)| {
            assert!(!message.to_string().contains("external:"));
            origins
                .iter()
                .map(|(owner, id, _)| tags[&(*owner, id.as_str())])
                .collect::<Vec<_>>()
        })
        .collect();
    assert_eq!(
        resolved,
        [
            vec!["external:q"],
            vec!["external:t", "external:a1", "external:b"],
            vec!["external:b"],
            vec!["external:a1"],
            vec!["external:a2", "external:c"],
            vec!["external:a2"],
            vec!["external:c"],
        ]
    );

    let neutral = neutral_rows(&rows);
    assert_eq!(
        neutral.iter().map(|e| e.written_at).collect::<Vec<_>>(),
        [70, 1001, 2002, 2002, 3003, 3003, 3003]
    );
    for index in [2, 3, 5, 6] {
        assert!(neutral[index].parts.is_empty());
    }
    assert!(neutral[1].usage.is_none());
    assert!(matches!(&neutral[0].parts[0].body, PartBody::Text {text} if text == "Question\r\n"));
    assert!(
        matches!(&neutral[1].parts[0].body, PartBody::Text {text} if text.contains("Checking it."))
    );
    for (row, part, alias, status, output) in [
        (1, 1, "call_91_1", NeutralStatus::Completed, first),
        (1, 2, "call_91_2", NeutralStatus::Error, failure),
        (4, 0, "call_170_0", NeutralStatus::Completed, "later output"),
        (4, 1, "call_170_1", NeutralStatus::Completed, ""),
    ] {
        let part = &neutral[row].parts[part];
        let PartBody::Tool(tool) = &part.body else {
            panic!("expected a call at {row}:{}", part.id);
        };
        assert_eq!(part.id, alias);
        assert_eq!(tool.call_id, alias);
        assert_eq!(tool.status, status);
        assert_eq!(tool.output.as_deref(), Some(output));
    }
}

#[test]
fn encodes_exact_pi_api_and_stop_for_text_replies() {
    let entries = [entry(
        12,
        755,
        Role::Assistant,
        vec![text("reply", "Answer ☃\n")],
    )];
    for (provider, api) in [
        ("anthropic", "anthropic-messages"),
        ("openai", "openai-responses"),
    ] {
        assert_eq!(
            encode(&entries, SESSION, provider, MODEL, CWD, &BTreeMap::new()).unwrap(),
            vec![(
                json!({
                    "role":"assistant", "timestamp":755, "provider":provider, "model":MODEL,
                    "api":api, "stopReason":"stop", "usage":zero_usage(),
                    "content":[{"type":"text", "text":"Answer ☃\n"}],
                }),
                vec![origin(12, "reply", false)]
            )],
        );
    }
    assert!(encode(
        &entries,
        SESSION,
        "openai-fleet",
        MODEL,
        CWD,
        &BTreeMap::new()
    )
    .is_err());
}

#[test]
fn preserves_text_between_calls_and_counts_it_in_aliases() {
    let entries = [entry(
        21,
        100,
        Role::Assistant,
        vec![
            tool_part(tool(
                "A",
                "lookup",
                json!({}),
                ToolStatus::Completed,
                "found",
            )),
            text("T", "between"),
            tool_part(tool("B", "list", json!({}), ToolStatus::Completed, "done")),
        ],
    )];
    let rows = encode(&entries, SESSION, "openai", MODEL, CWD, &BTreeMap::new()).unwrap();
    assert_eq!(
        rows,
        vec![
            (
                json!({
                    "role":"assistant", "timestamp":100, "provider":"openai", "model":MODEL,
                    "api":"openai-responses", "stopReason":"toolUse", "usage":zero_usage(),
                    "content":[
                        {"type":"toolCall", "id":"call_21_0", "name":"lookup", "arguments":{}},
                        {"type":"text", "text":"between"},
                        {"type":"toolCall", "id":"call_21_2", "name":"list", "arguments":{}},
                    ],
                }),
                vec![
                    origin(21, "A", false),
                    origin(21, "T", false),
                    origin(21, "B", false)
                ]
            ),
            (
                json!({"role":"toolResult", "timestamp":100, "toolCallId":"call_21_0", "toolName":"lookup", "isError":false, "content":[{"type":"text", "text":"found"}]}),
                vec![origin(21, "A", true)]
            ),
            (
                json!({"role":"toolResult", "timestamp":100, "toolCallId":"call_21_2", "toolName":"list", "isError":false, "content":[{"type":"text", "text":"done"}]}),
                vec![origin(21, "B", true)]
            ),
        ]
    );
}

fn png() -> (FilePart, Vec<u8>) {
    let reference = MediaRef::new(MEDIA_REF.into(), "image/png".into(), 69, PNG_SHA256.into());
    let mut file = FilePart::new("image".into(), reference);
    file.name = Some("archive-image-name.png".into());
    file.width = Some(1);
    (file, STANDARD.decode(PNG).unwrap())
}

#[test]
fn encodes_ordered_user_text_and_png_and_an_image_only_message() {
    let (file, bytes) = png();
    let entries = [
        entry(
            4,
            101,
            Role::User,
            vec![
                text("before", "  See\n"),
                Part::File(file.clone()),
                text("after", " this. "),
            ],
        ),
        entry(10, 102, Role::User, vec![Part::File(file)]),
    ];
    let rows = encode(
        &entries,
        SESSION,
        "anthropic",
        MODEL,
        CWD,
        &BTreeMap::from([(MEDIA_REF.into(), bytes.clone())]),
    )
    .unwrap();
    assert_eq!(
        rows,
        vec![
            (
                json!({"role":"user", "timestamp":101, "content":[
                    {"type":"text", "text":"  See\n"},
                    {"type":"image", "mimeType":"image/png", "data":PNG},
                    {"type":"text", "text":" this. "},
                ]}),
                vec![
                    origin(4, "before", false),
                    origin(4, "image", false),
                    origin(4, "after", false)
                ]
            ),
            (
                json!({"role":"user", "timestamp":102, "content":[{"type":"image", "mimeType":"image/png", "data":PNG}]}),
                vec![origin(10, "image", false)]
            ),
        ]
    );
    for (row, block) in [(0, 1), (1, 0)] {
        assert_eq!(
            STANDARD
                .decode(rows[row].0["content"][block]["data"].as_str().unwrap())
                .unwrap(),
            bytes
        );
    }
    let neutral = neutral_rows(&rows);
    assert_eq!(neutral[0].parts.len(), 3);
    assert_eq!(neutral[1].parts.len(), 1);
    assert!(matches!(&neutral[0].parts[0].body, PartBody::Text {text} if text == "  See\n"));
    assert!(matches!(&neutral[0].parts[2].body, PartBody::Text {text} if text == " this. "));
    for (row, block) in [(0, 1), (1, 0)] {
        let PartBody::File(file) = &neutral[row].parts[block].body else {
            panic!("expected a PNG at row {row} block {block}");
        };
        assert!(file.is_image());
        assert_eq!(file.size, Some(69));
    }
}

fn refuse(label: &str, entries: &[Entry], media: &BTreeMap<String, Vec<u8>>) {
    let result = encode(entries, SESSION, "anthropic", MODEL, CWD, media);
    assert!(result.is_err(), "accepted {label}: {result:?}");
}

fn refuse_image(label: &str, file: FilePart, media: BTreeMap<String, Vec<u8>>) {
    refuse(
        label,
        &[entry(8, 205, Role::User, vec![Part::File(file)])],
        &media,
    );
}

#[test]
fn refuses_missing_media_or_invalid_png_metadata_and_headers() {
    let (file, bytes) = png();
    refuse_image(
        "media only under the filename",
        file.clone(),
        BTreeMap::from([(file.name.clone().unwrap(), bytes.clone())]),
    );
    let media = BTreeMap::from([(MEDIA_REF.into(), bytes.clone())]);

    let mut wrong = file.clone();
    wrong.bytes += 1;
    refuse_image("wrong byte count", wrong, media.clone());
    let mut wrong = file.clone();
    wrong.sha256 = "00".repeat(32);
    refuse_image("wrong digest", wrong, media.clone());
    let mut wrong = file.clone();
    wrong.mime = "image/jpeg".into();
    refuse_image("PNG labelled as JPEG", wrong, media.clone());
    let mut wrong = file.clone();
    wrong.reasoning = true;
    refuse_image("reasoning image", wrong, media);

    let mut wrong_signature = bytes.clone();
    wrong_signature[7] = 0;
    let mut wrong_header = bytes.clone();
    wrong_header[15] = b'Z';
    for (label, impostor) in [
        ("wrong PNG signature", wrong_signature),
        ("wrong IHDR", wrong_header),
        ("only 23 bytes", bytes[..23].to_vec()),
    ] {
        let mut wrong = file.clone();
        wrong.bytes = impostor.len() as u64;
        wrong.sha256 = format!("{:x}", Sha256::digest(&impostor));
        refuse_image(label, wrong, BTreeMap::from([(MEDIA_REF.into(), impostor)]));
    }
}

fn indexed_batch() -> Vec<Entry> {
    vec![
        entry(42, 70, Role::User, vec![text("Q", "Question")]),
        entry(
            91,
            1001,
            Role::Assistant,
            vec![
                tool_part(indexed(
                    tool("A", "lookup", json!({}), ToolStatus::Completed, "found"),
                    1,
                )),
                tool_part(indexed(
                    tool("B", "list", json!({}), ToolStatus::Completed, "done"),
                    0,
                )),
            ],
        ),
        entry(143, 2002, Role::Tool, vec![]),
    ]
}

fn call_at(batch: &mut [Entry], part: usize) -> &mut ToolPart {
    let Part::Tool(call) = &mut batch[1].parts[part] else {
        panic!("expected a call at assistant part {part}");
    };
    call
}

#[test]
fn refuses_inconsistent_result_slots_and_carriers() {
    let reject = |label, mutate: fn(&mut Vec<Entry>)| {
        let mut batch = indexed_batch();
        mutate(&mut batch);
        refuse(label, &batch, &BTreeMap::new());
    };
    reject("mixed inline and indexed results", |batch| {
        call_at(batch, 1).set_result_slot(None);
    });
    reject("missing result index", |batch| {
        call_at(batch, 1).result_index = None
    });
    reject("missing result entry", |batch| {
        call_at(batch, 1).result_entry = None
    });
    reject("duplicate slots", |batch| {
        call_at(batch, 1).result_index = Some(1)
    });
    reject("gapped slots", |batch| {
        call_at(batch, 0).result_index = Some(2)
    });
    reject("out-of-range slot", |batch| {
        call_at(batch, 0).result_index = Some(u64::MAX)
    });
    reject("wrong carrier ordinal", |batch| {
        call_at(batch, 1).result_entry = Some(142)
    });
    reject("missing carrier", |batch| {
        batch.pop();
    });
    reject("nonadjacent carrier", |batch| {
        batch.insert(
            2,
            entry(
                120,
                1777,
                Role::User,
                vec![text("other", "Intervening question")],
            ),
        );
    });
    reject("carrier with a different role", |batch| {
        batch[2] = entry(143, 2002, Role::User, vec![text("other", "Not a carrier")]);
    });
    reject("carrier with parts", |batch| {
        batch[2].parts.push(text("result", "Extra content"))
    });
    reject("orphan carrier after inline calls", |batch| {
        call_at(batch, 0).set_result_slot(None);
        call_at(batch, 1).set_result_slot(None);
    });
    refuse(
        "orphan carrier at start",
        &[entry(143, 2002, Role::Tool, vec![])],
        &BTreeMap::new(),
    );
}

#[test]
fn requires_valid_source_identity_order_and_safe_timestamps() {
    let media = BTreeMap::new();
    for (label, other) in [
        ("duplicate entry ordinal", 42),
        ("decreasing entry ordinal", 41),
    ] {
        let mut batch = indexed_batch();
        batch[1].source_entry = other;
        refuse(label, &batch, &media);
    }
    for index in 0..3 {
        let mut batch = indexed_batch();
        batch[index].source_mid.clear();
        refuse("empty original message ID", &batch, &media);
        for at_ms in [None, Some(-1), Some(9_007_199_254_740_992), Some(i64::MAX)] {
            let mut batch = indexed_batch();
            batch[index].at_ms = at_ms;
            refuse("invalid message or carrier timestamp", &batch, &media);
        }
    }
    let mut batch = indexed_batch();
    batch[0].at_ms = Some(0);
    batch[2].at_ms = Some(9_007_199_254_740_991);
    let rows = encode(&batch, SESSION, "anthropic", MODEL, CWD, &media).unwrap();
    assert_eq!(rows[0].0["timestamp"], 0);
    for (result, _) in &rows[2..] {
        assert_eq!(result["timestamp"].as_i64(), Some(9_007_199_254_740_991));
    }
}

#[test]
fn refuses_incompatible_messages_and_nonportable_parts() {
    let (file, bytes) = png();
    let media = BTreeMap::from([(MEDIA_REF.into(), bytes)]);
    let call = tool_part(tool(
        "A",
        "lookup",
        json!({}),
        ToolStatus::Completed,
        "found",
    ));
    let mut omitted = TextPart::new("T".into(), "visible".into());
    omitted.omitted = true;
    let mut sealed = TextPart::new("T".into(), "visible".into());
    sealed.seal = Seal::Encrypted;
    let mut signed = TextPart::new("T".into(), "visible".into());
    signed.seal = Seal::Signed;
    let mut signature = TextPart::new("T".into(), "visible".into());
    signature.signature = Some(Signature::new(
        "anthropic".into(),
        MODEL.into(),
        "YQ==".into(),
    ));
    for (label, role, parts) in [
        ("empty user", Role::User, vec![]),
        ("empty assistant", Role::Assistant, vec![]),
        ("empty text", Role::User, vec![text("T", "")]),
        (
            "duplicate part ID",
            Role::Assistant,
            vec![text("A", "duplicate"), call.clone()],
        ),
        ("user tool", Role::User, vec![call]),
        ("assistant file", Role::Assistant, vec![Part::File(file)]),
        ("system text", Role::System, vec![text("T", "system")]),
        (
            "reasoning",
            Role::Assistant,
            vec![Part::Reasoning(ReasoningPart::new("reason".into()))],
        ),
        (
            "opaque",
            Role::Assistant,
            vec![Part::Opaque(OpaquePart::new(
                "opaque".into(),
                "foreign".into(),
            ))],
        ),
        ("omitted", Role::User, vec![Part::Text(omitted)]),
        ("encrypted", Role::User, vec![Part::Text(sealed)]),
        ("signed seal", Role::User, vec![Part::Text(signed)]),
        (
            "signature without seal",
            Role::User,
            vec![Part::Text(signature)],
        ),
    ] {
        refuse(label, &[entry(91, 1001, role, parts)], &media);
    }
}

#[test]
fn refuses_tool_results_that_are_not_portable_scalar_text() {
    let reject = |label, mutate: fn(&mut ToolPart)| {
        let mut call = tool("A", "lookup", json!({}), ToolStatus::Completed, "é");
        mutate(&mut call);
        refuse(
            label,
            &[
                entry(42, 70, Role::User, vec![text("Q", "Question")]),
                entry(91, 1001, Role::Assistant, vec![tool_part(call)]),
            ],
            &BTreeMap::new(),
        );
    };
    reject("running tool", |call| call.status = ToolStatus::Running);
    reject("denied tool", |call| call.status = ToolStatus::Denied);
    reject("provider execution", |call| call.provider_executed = true);
    reject("approval metadata", |call| {
        call.approval = Some(Approval::new(true))
    });
    reject("delivered send", |call| {
        call.delivered
            .push(Delivered::new("sender".into(), "send".into()))
    });
    reject("missing scalar output", |call| call.output = None);
    reject("missing format", |call| call.output_format = None);
    reject("JSON format", |call| {
        call.output = Some("42".into());
        call.output_format = Some(OutputFormat::Json);
    });
    reject("UTF-8 length mismatch", |call| call.output_bytes = Some(1));
    reject("present but empty output parts", |call| {
        call.output_parts = Some(vec![])
    });
    reject("text-only output parts", |call| {
        call.output_parts = Some(vec![ResultPart::Text(ResultText::new("result".into()))])
    });
    reject("attachment", |call| {
        call.attachments = Some(vec![Attachment::Opaque(OpaqueAttachment::new(
            "id".into(),
            "attachment".into(),
        ))]);
    });
}
