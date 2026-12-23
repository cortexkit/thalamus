use super::*;
use crate::neutral::{opencode2, Known};
use cortexkit_role_compaction::{
    part::{PartBody, ToolStatus as ReadToolStatus, Transport},
    read::Role as ReadRole,
};
use cortexkit_role_llm_runner::{
    harness_move::{MediaRef, OpaquePart, ReasoningPart, Signature, TextPart},
    tool_result_limit::{cut_note, ResultCut},
};

const SESSION: &str = "ses_destination";
const PROVIDER: &str = "target-provider";
const MODEL: &str = "target-model";
const USER_TEXT: &str = " leading\r\n<source-tag>literal</source-tag>\t🦀 ";
const ASSISTANT_TEXT: &str = "Before the tools: <source-tag>literal</source-tag> 🦀";
const PNG: &str = "iVBORw0KGgoAAAANSUhEUgAAAAIAAAACCAIAAAD91JpzAAAAEklEQVR4nGM8ISfHwMDAxAAGAA0EAQijE05aAAAAAElFTkSuQmCC";
const OTHER_PNG: &str = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mNkYPhfDwAChwGA60e6kgAAAABJRU5ErkJggg==";

fn entry(source_entry: u64, at_ms: i64, role: Role, parts: Vec<Part>) -> Entry {
    let mut entry = Entry::new(
        source_entry,
        format!("archive-mid-{source_entry}"),
        role,
        parts,
    );
    entry.at_ms = Some(at_ms);
    entry.run = Some("archive-run".into());
    entry
}

fn text(id: &str, body: &str) -> Part {
    Part::Text(TextPart::new(id.into(), body.into()))
}

fn call(id: &str, name: &str, input: Value, status: ToolStatus, output: &str) -> ToolPart {
    let mut call = ToolPart::new(
        id.into(),
        "reused-provider-id".into(),
        name.into(),
        input,
        status,
    );
    call.output_format = Some(OutputFormat::Text);
    call.output = Some(output.into());
    call.output_bytes = Some(output.len() as u64);
    call
}

fn tool(call: ToolPart) -> Part {
    Part::Tool(Box::new(call))
}

fn file(id: &str, key: &str, bytes: &[u8]) -> FilePart {
    FilePart::new(
        id.into(),
        MediaRef::new(
            key.into(),
            "image/png".into(),
            bytes.len() as u64,
            sha256_hex(bytes),
        ),
    )
}

fn encode_here(entries: &[Entry], media: &BTreeMap<String, Vec<u8>>) -> Result<Vec<Row>, String> {
    encode(entries, SESSION, PROVIDER, MODEL, "/synthetic/cwd", media)
}

fn assert_fresh_ids(first: &[Row], second: &[Row]) {
    let mut ids = HashSet::new();
    for (row, _) in first.iter().chain(second) {
        let id = row["id"].as_str().expect("native message ID");
        assert!(id.starts_with("msg_"), "not an OpenCode message ID: {id}");
        assert!(ids.insert(id), "reused message ID: {id}");
    }
}

#[test]
fn indexed_and_inline_calls_keep_native_order_aliases_and_origins() {
    let mut question = TextPart::new("Q".into(), USER_TEXT.into());
    question.host_written = true;
    let a_input = json!({"path": "a", "nested": [1, {"label": "é"}]});
    let b_input = json!({"path": "b", "confirm": false});
    let c_input = json!({"args": ["", null]});
    let a_output = "ok α\r\n";
    let cut = ResultCut::new(4, 900);
    let note = cut_note(&cut);
    let error = format!("échec\r\n{note}\r\n");
    let a = call(
        "A",
        "read",
        a_input.clone(),
        ToolStatus::Completed,
        a_output,
    );
    let mut indexed_a = a.clone();
    indexed_a.result_entry = Some(143);
    indexed_a.result_index = Some(1);
    let mut b = call("B", "edit", b_input.clone(), ToolStatus::Error, &error);
    b.result_entry = Some(143);
    b.result_index = Some(0);
    b.cut = Some(cut);
    let mut c = call("C", "other", c_input.clone(), ToolStatus::Completed, "");
    c.output_bytes = None;
    let entries = [
        entry(80, 999, Role::User, vec![Part::Text(question)]),
        entry(
            91,
            1001,
            Role::Assistant,
            vec![text("T", ASSISTANT_TEXT), tool(indexed_a), tool(b)],
        ),
        entry(143, 2002, Role::Tool, vec![]),
        entry(170, 3003, Role::Assistant, vec![tool(a), tool(c)]),
        entry(
            201,
            4004,
            Role::Assistant,
            vec![text("T", "  final reply\r\n")],
        ),
    ];
    let first = encode_here(&entries, &BTreeMap::new()).unwrap();
    let second = encode_here(&entries, &BTreeMap::new()).unwrap();
    assert_eq!(first.len(), 4, "the carrier adds no row");
    assert_eq!(second.len(), first.len());
    assert_fresh_ids(&first, &second);

    let row_origins: Vec<_> = first
        .iter()
        .map(|(_, v)| {
            v.iter()
                .map(|(owner, id, result)| (*owner, id.as_str(), *result))
                .collect::<Vec<_>>()
        })
        .collect();
    assert_eq!(
        row_origins,
        [
            vec![(80, "Q", false)],
            vec![(91, "T", false), (91, "A", false), (91, "B", false)],
            vec![(170, "A", false), (170, "C", false)],
            vec![(201, "T", false)],
        ]
    );
    let tags = BTreeMap::from([
        ((80, "Q"), "external-q"),
        ((91, "T"), "external-before"),
        ((91, "A"), "external-first-a"),
        ((91, "B"), "external-first-b"),
        ((170, "A"), "external-next-a"),
        ((170, "C"), "external-next-c"),
        ((201, "T"), "external-final"),
    ]);
    let resolved: Vec<_> = row_origins
        .iter()
        .flatten()
        .map(|(owner, id, _)| tags[&(*owner, *id)])
        .collect();
    assert_eq!(
        resolved,
        [
            "external-q",
            "external-before",
            "external-first-a",
            "external-first-b",
            "external-next-a",
            "external-next-c",
            "external-final"
        ]
    );
    for ((one, one_origins), (two, two_origins)) in first.iter().zip(&second) {
        assert_eq!(one_origins, two_origins);
        let mut one = one.as_object().unwrap().clone();
        let mut two = two.as_object().unwrap().clone();
        one.remove("id");
        two.remove("id");
        assert_eq!(one, two, "only the native message ID may differ");
        let native = Value::Object(one).to_string();
        for tag in tags.values() {
            assert!(!native.contains(tag));
        }
        for archived in [
            "archive-mid-",
            "archive-run",
            "host_written",
            "reused-provider-id",
        ] {
            assert!(
                !native.contains(archived),
                "archive data leaked: {archived}"
            );
        }
    }

    assert_eq!(
        first[0].0,
        json!({
            "type": "user", "id": first[0].0["id"], "sessionID": SESSION,
            "time": {"created": 999}, "text": USER_TEXT, "files": [],
        })
    );
    let a_state = json!({"status": "completed", "input": a_input, "content": [{"type": "text", "text": a_output}]});
    let b_state = json!({"status": "error", "input": b_input, "error": {"type": "tool.error", "message": error}});
    let c_state =
        json!({"status": "completed", "input": c_input, "content": [{"type": "text", "text": ""}]});
    assert_eq!(
        first[1].0["content"],
        json!([
            {"type": "text", "text": ASSISTANT_TEXT},
            {"type": "tool", "id": "call_91_1", "name": "read", "executed": false, "state": a_state,
             "time": {"created": 1001, "ran": 2002, "completed": 2002}},
            {"type": "tool", "id": "call_91_2", "name": "edit", "executed": false, "state": b_state,
             "time": {"created": 1001, "ran": 2002, "completed": 2002}},
        ])
    );
    let native_error = &first[1].0["content"][2]["state"];
    assert!(native_error.get("content").is_none());
    assert_eq!(
        native_error["error"]["message"]
            .as_str()
            .unwrap()
            .matches(&note)
            .count(),
        1
    );
    assert_eq!(
        first[2].0["content"],
        json!([
            {"type": "tool", "id": "call_170_0", "name": "read", "executed": false, "state": a_state,
             "time": {"created": 3003, "ran": 3003, "completed": 3003}},
            {"type": "tool", "id": "call_170_1", "name": "other", "executed": false, "state": c_state,
             "time": {"created": 3003, "ran": 3003, "completed": 3003}},
        ])
    );
    assert_eq!(
        first[3].0["content"],
        json!([{"type": "text", "text": "  final reply\r\n"}])
    );
    for ((row, _), (created, finish)) in
        first[1..]
            .iter()
            .zip([(1001, "tool-calls"), (3003, "tool-calls"), (4004, "stop")])
    {
        assert_eq!(
            *row,
            json!({
                "type": "assistant", "id": row["id"], "sessionID": SESSION,
                "time": {"created": created, "completed": created}, "content": row["content"],
                "agent": DEFAULT_AGENT, "model": {"providerID": PROVIDER, "id": MODEL},
                "finish": finish, "cost": 0,
                "tokens": {"input": 0, "output": 0, "reasoning": 0, "cache": {"read": 0, "write": 0}},
            })
        );
    }

    let native: Vec<_> = first.iter().map(|(row, _)| row).collect();
    let decoded = opencode2::entries(&native, 1, &Known::default()).unwrap();
    assert_eq!(decoded.len(), 4);
    assert_eq!(decoded[0].role, ReadRole::User);
    assert_eq!(
        decoded[0].parts[0].body,
        PartBody::Text {
            text: USER_TEXT.into()
        }
    );
    for ((entry, count), created) in decoded[1..].iter().zip([3, 2, 1]).zip([1001, 3003, 4004]) {
        assert_eq!(entry.role, ReadRole::Assistant);
        assert_eq!(entry.parts.len(), count);
        assert_eq!(entry.written_at, created);
    }
    for (part, (alias, name, input, status, output)) in
        decoded[1].parts[1..].iter().chain(&decoded[2].parts).zip([
            (
                "call_91_1",
                "read",
                &a_input,
                ReadToolStatus::Completed,
                a_output,
            ),
            (
                "call_91_2",
                "edit",
                &b_input,
                ReadToolStatus::Error,
                error.as_str(),
            ),
            (
                "call_170_0",
                "read",
                &a_input,
                ReadToolStatus::Completed,
                a_output,
            ),
            (
                "call_170_1",
                "other",
                &c_input,
                ReadToolStatus::Completed,
                "",
            ),
        ])
    {
        let PartBody::Tool(tool) = &part.body else {
            panic!("expected a decoded tool call")
        };
        assert_eq!(tool.call_id, alias);
        assert_eq!(tool.name, name);
        assert_eq!(tool.status, status);
        assert_eq!(tool.output.as_deref(), Some(output));
        assert_eq!(tool.input, *input);
    }
    assert!(matches!(&decoded[1].parts[0].body, PartBody::Text { .. }));
    assert!(matches!(&decoded[3].parts[0].body, PartBody::Text { .. }));
}

#[test]
fn pngs_follow_text_or_take_the_only_slots_and_round_trip() {
    let bytes = STANDARD.decode(PNG).unwrap();
    let other = STANDARD.decode(OTHER_PNG).unwrap();
    let first = Part::File(file("F1", "ref1", &bytes));
    let second = Part::File(file("F2", "ref2", &other));
    let media = BTreeMap::from([
        ("ref1".into(), bytes.clone()),
        ("ref2".into(), other.clone()),
    ]);
    let rows = encode_here(
        &[
            entry(
                1,
                0,
                Role::User,
                vec![text("T", USER_TEXT), first.clone(), second.clone()],
            ),
            entry(10, 23, Role::User, vec![second, first]),
        ],
        &media,
    )
    .unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].0["text"], USER_TEXT);
    assert_eq!(
        rows[0].1,
        [
            (1, "T".into(), false),
            (1, "F1".into(), false),
            (1, "F2".into(), false)
        ]
    );
    assert_eq!(rows[1].0["text"], "");
    assert_eq!(
        rows[1].1,
        [(10, "F2".into(), false), (10, "F1".into(), false)]
    );
    for ((row, _), (at, expected)) in rows.iter().zip([
        (0, [(&bytes, PNG), (&other, OTHER_PNG)]),
        (23, [(&other, OTHER_PNG), (&bytes, PNG)]),
    ]) {
        assert_eq!(row["time"], json!({"created": at}));
        assert_eq!(row["type"], "user");
        assert_eq!(row["sessionID"], SESSION);
        let files = row["files"].as_array().unwrap();
        assert_eq!(files.len(), 2);
        for (file, (bytes, base64)) in files.iter().zip(expected) {
            assert_eq!(
                file,
                &json!({"mime": "image/png", "data": base64, "source": {"type": "inline"}})
            );
            assert_eq!(
                &STANDARD.decode(file["data"].as_str().unwrap()).unwrap(),
                bytes
            );
        }
    }

    let native: Vec<_> = rows.iter().map(|(row, _)| row).collect();
    let decoded = opencode2::entries(&native, 1, &Known::default()).unwrap();
    assert_eq!(decoded.len(), 2);
    assert_eq!(decoded[0].parts.len(), 3);
    assert_eq!(
        decoded[0].parts[0].body,
        PartBody::Text {
            text: USER_TEXT.into()
        }
    );
    assert_eq!(decoded[1].parts.len(), 2, "file-only user has no text slot");
    for (parts, expected) in [
        (&decoded[0].parts[1..], [&bytes, &other]),
        (&decoded[1].parts[..], [&other, &bytes]),
    ] {
        for (part, bytes) in parts.iter().zip(expected) {
            let PartBody::File(file) = &part.body else {
                panic!("expected a decoded file")
            };
            assert_eq!(file.mime, "image/png");
            assert_eq!(file.transport, Transport::Inline);
            assert_eq!(file.size, Some(bytes.len() as u64));
        }
    }
}

#[test]
fn invalid_inline_pngs_are_rejected_independently() {
    let bytes = STANDARD.decode(PNG).unwrap();
    let valid = file("F", "ref", &bytes);
    let mut wrong_mime = valid.clone();
    wrong_mime.mime = "image/jpeg".into();
    let mut wrong_length = valid.clone();
    wrong_length.bytes += 1;
    let mut wrong_digest = valid.clone();
    wrong_digest.sha256 = "a".repeat(64);
    let mut reasoning = valid.clone();
    reasoning.reasoning = true;
    let mut bad_signature = bytes.clone();
    bad_signature[7] ^= 1;
    let mut bad_header = bytes.clone();
    bad_header[12..16].copy_from_slice(b"JUNK");
    let check = |label, part, media: BTreeMap<String, Vec<u8>>| {
        let entries = [entry(1, 10, Role::User, vec![Part::File(part)])];
        assert!(encode_here(&entries, &media).is_err(), "accepted {label}");
    };
    check(
        "missing media ref",
        valid,
        BTreeMap::from([("other-ref".into(), bytes.clone())]),
    );
    for (label, part) in [
        ("wrong MIME", wrong_mime),
        ("wrong length", wrong_length),
        ("wrong digest", wrong_digest),
        ("reasoning image", reasoning),
    ] {
        check(label, part, BTreeMap::from([("ref".into(), bytes.clone())]));
    }
    for (label, invalid) in [
        ("short file", bytes[..23].to_vec()),
        ("bad signature", bad_signature),
        ("bad header", bad_header),
    ] {
        check(
            label,
            file("F", "ref", &invalid),
            BTreeMap::from([("ref".into(), invalid)]),
        );
    }
}

#[test]
fn malformed_result_layouts_refuse_the_whole_batch() {
    let make = |(target_a, index_a), (target_b, index_b)| {
        let mut a = call("A", "read", json!({}), ToolStatus::Completed, "a");
        let mut b = call("B", "read", json!({}), ToolStatus::Completed, "b");
        (a.result_entry, a.result_index) = (target_a, index_a);
        (b.result_entry, b.result_index) = (target_b, index_b);
        entry(91, 1001, Role::Assistant, vec![tool(a), tool(b)])
    };
    let check = |label, assistant, tail: Vec<Entry>| {
        let mut batch = vec![
            entry(80, 999, Role::User, vec![text("Q", "prefix")]),
            assistant,
        ];
        batch.extend(tail);
        assert!(
            encode_here(&batch, &BTreeMap::new()).is_err(),
            "accepted {label}"
        );
    };
    let carrier = entry(143, 2002, Role::Tool, vec![]);
    let a = (Some(143), Some(1));
    let b = (Some(143), Some(0));
    let inline = (None, None);
    for (label, a, b) in [
        ("mixed layout", a, inline),
        ("mixed layout reversed", inline, b),
        ("missing index", (Some(143), None), b),
        ("missing entry", (None, Some(1)), b),
        ("duplicate index", b, b),
        ("gapped indices", (Some(143), Some(2)), b),
        ("out-of-range index", (Some(143), Some(u64::MAX)), b),
        ("wrong carrier ordinal", (Some(142), Some(1)), b),
        ("orphan following inline calls", inline, inline),
    ] {
        check(label, make(a, b), vec![carrier.clone()]);
    }
    check("missing carrier", make(a, b), vec![]);
    check(
        "wrong carrier role",
        make(a, b),
        vec![entry(143, 2002, Role::User, vec![text("T", "standalone")])],
    );
    check(
        "nonempty carrier",
        make(a, b),
        vec![entry(143, 2002, Role::Tool, vec![text("T", "not empty")])],
    );
    check(
        "nonadjacent carrier",
        make(a, b),
        vec![
            entry(100, 1500, Role::User, vec![text("T", "in between")]),
            carrier.clone(),
        ],
    );
    check(
        "two carriers",
        make(a, b),
        vec![carrier.clone(), entry(144, 2003, Role::Tool, vec![])],
    );
    for (label, at_ms) in [
        ("carrier without timestamp", None),
        ("negative carrier time", Some(-1)),
        ("rounded carrier time", Some((1_i64 << 53) + 1)),
    ] {
        let mut carrier = carrier.clone();
        carrier.at_ms = at_ms;
        check(label, make(a, b), vec![carrier]);
    }
    assert!(
        encode_here(&[carrier], &BTreeMap::new()).is_err(),
        "orphan carrier at start"
    );
}

#[test]
fn invalid_entry_metadata_and_unportable_parts_are_rejected() {
    let check = |label, batch: &[Entry]| {
        assert!(
            encode_here(batch, &BTreeMap::new()).is_err(),
            "accepted {label}"
        )
    };
    let valid = entry(20, 100, Role::User, vec![text("T", "valid")]);
    check("duplicate ordinal", &[valid.clone(), valid.clone()]);
    check(
        "decreasing ordinal",
        &[
            valid.clone(),
            entry(19, 100, Role::User, vec![text("T", "older")]),
        ],
    );
    let mut no_id = valid.clone();
    no_id.source_mid.clear();
    check("empty source ID", &[no_id]);
    for (label, time) in [
        ("missing timestamp", None),
        ("negative timestamp", Some(-1)),
        ("rounded timestamp", Some((1_i64 << 53) + 1)),
        ("rounded timestamp at i64 limit", Some(i64::MAX)),
    ] {
        let mut invalid = valid.clone();
        invalid.at_ms = time;
        check(label, &[invalid]);
    }
    for role in [Role::User, Role::Assistant] {
        check("empty ordinary entry", &[entry(20, 100, role, vec![])]);
        check("empty text", &[entry(20, 100, role, vec![text("T", "")])]);
        check(
            "duplicate part ID",
            &[entry(20, 100, role, vec![text("T", "a"), text("T", "b")])],
        );
    }
    let signature = Signature::new("provider".into(), "model".into(), "c2ln".into());
    for (label, seal, signed, omitted) in [
        ("signed seal", Seal::Signed, false, false),
        ("encrypted seal", Seal::Encrypted, false, false),
        ("signature without seal", Seal::None, true, false),
        ("omitted text", Seal::None, false, true),
    ] {
        let mut part = TextPart::new("T".into(), "unsupported".into());
        part.seal = seal;
        part.signature = signed.then(|| signature.clone());
        part.omitted = omitted;
        check(
            label,
            &[entry(20, 100, Role::Assistant, vec![Part::Text(part)])],
        );
    }
    check(
        "system role",
        &[entry(20, 100, Role::System, vec![text("T", "system")])],
    );
    check(
        "reasoning",
        &[entry(
            20,
            100,
            Role::Assistant,
            vec![Part::Reasoning(ReasoningPart::new("R".into()))],
        )],
    );
    check(
        "opaque",
        &[entry(
            20,
            100,
            Role::Assistant,
            vec![Part::Opaque(OpaquePart::new("O".into(), "vendor".into()))],
        )],
    );
    check(
        "user call",
        &[entry(
            20,
            100,
            Role::User,
            vec![tool(call(
                "A",
                "read",
                json!({}),
                ToolStatus::Completed,
                "out",
            ))],
        )],
    );
    check(
        "assistant file",
        &[entry(
            20,
            100,
            Role::Assistant,
            vec![Part::File(file("F", "ref", b"bytes"))],
        )],
    );
}

#[test]
fn user_text_spans_that_cannot_keep_their_slots_are_rejected() {
    let bytes = STANDARD.decode(PNG).unwrap();
    let png = Part::File(file("F", "ref", &bytes));
    let media = BTreeMap::from([("ref".into(), bytes)]);
    for parts in [
        vec![text("T1", "one"), text("T2", "two")],
        vec![text("T1", "one"), png.clone(), text("T2", "two")],
        vec![png, text("T1", "not leading")],
    ] {
        assert!(encode_here(&[entry(20, 100, Role::User, parts)], &media).is_err());
    }
}

#[test]
fn tools_require_a_portable_terminal_scalar_text_result() {
    let valid = serde_json::to_value(tool(call(
        "A",
        "read",
        json!({}),
        ToolStatus::Completed,
        "é",
    )))
    .unwrap();
    let check = |label: &str, value| {
        let part = serde_json::from_value(value)
            .unwrap_or_else(|err| panic!("bad fixture for {label}: {err}"));
        let assistant = entry(91, 1001, Role::Assistant, vec![text("T", "before"), part]);
        assert!(
            encode_here(&[assistant], &BTreeMap::new()).is_err(),
            "accepted {label}"
        );
    };
    for (field, invalid) in [
        ("status", json!("running")),
        ("status", json!("denied")),
        ("provider_executed", json!(true)),
        ("approval", json!({"approved": false})),
        (
            "delivered",
            json!([{"sender": "synthetic", "text": "send", "text_bytes": 4}]),
        ),
        ("output_format", json!("json")),
        ("output_bytes", json!(1)),
        ("output_parts", json!([{"kind": "text", "text": "é"}])),
        ("output_parts", json!([])),
        (
            "attachments",
            json!([{"kind": "opaque", "id": "opaque", "provider_kind": "vendor"}]),
        ),
        ("attachments", json!([])),
        (
            "signature",
            json!({"provider": "p", "model": "m", "data": "c2ln"}),
        ),
        ("omitted", json!(true)),
    ] {
        let mut part = valid.clone();
        part[field] = invalid;
        check(&format!("{field}={}", part[field]), part);
    }
    for required in ["output_format", "output"] {
        let mut part = valid.clone();
        part.as_object_mut().unwrap().remove(required);
        check(&format!("missing {required}"), part);
    }
}
