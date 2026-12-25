//! The names of a closed row's parts: every answer to an app has Model Runner's, `m7#0`, in every
//! member that names a part by its id, and the compaction provider keeps the positions.

use std::collections::BTreeSet;

use base64::{engine::general_purpose::STANDARD, Engine as _};
use thalamus_harness_archive::normalize;

use super::samples::{chat_with_a_dispatched_call, closed, in_use, moved, seal};
use super::*;

const HARNESSES: [&str; 4] = [OPENCODE2, PI, CLAUDE_CODE, ANTIGRAVITY];
const MODES: [&str; 4] = ["inline", "blocks", "media_refs", "descriptors"];
const OUTPUT: &str = "A long result that a display row cuts to its first few words";
const CALL_KEY: &str = "msg-extra/call-extra";

/// A chat that left `harness`'s own store: the harness's sample messages, and `extra` after them.
struct Moved {
    chat: Chat,
    messages: Vec<ClosedMessage>,
    border: Border,
    _files: tempfile::TempDir,
}

async fn sealed_chat(
    harness: &'static str,
    extra: impl FnOnce(u64, u64) -> Vec<ClosedMessage>,
) -> Moved {
    let chat = chat_with_a_dispatched_call(harness, true).await;
    let count = chat.entries().await.len() - 1;
    let mut messages = closed(&chat, count).await;
    let given = messages
        .iter()
        .flat_map(|message| {
            let tags = message.entry.parts.iter().filter_map(|part| part.tag);
            tags.chain(message.tag_base)
        })
        .max()
        .unwrap();
    messages.extend(extra(count as u64 + 1, given));
    let files = tempfile::tempdir().unwrap();
    let part = seal(files.path(), harness, &messages).await;
    let chat = moved(harness, files.path(), &part, in_use(harness)).await;
    Moved {
        chat,
        messages,
        border: part.through,
        _files: files,
    }
}

fn message(
    ordinal: u64,
    tag_base: u64,
    role: Role,
    parts: Vec<Part>,
    facts: Value,
) -> ClosedMessage {
    let mut facts = facts.as_object().unwrap().clone();
    facts.insert("written_at".into(), json!(1_300));
    NeutralMessage {
        entry: Entry::new(ordinal, format!("extra-{ordinal}"), role, 1_300, parts),
        left_out: Default::default(),
        tag_base: Some(tag_base),
        facts,
        results: Vec::new(),
        results_inline: false,
        result_forms: Vec::new(),
        media: Vec::new(),
        signatures: Vec::new(),
        listed: true,
    }
}

fn text(at: usize, text: &str, tag: u64) -> Part {
    Part::new(at.to_string(), PartBody::Text { text: text.into() }).with_tag(tag)
}

/// Words that the harness framed, a text of the harness beside a person's, and a call with its
/// result behind it in the same message. No harness's samples have all three.
fn framed_marked_and_called(first: u64, tag: u64) -> Vec<ClosedMessage> {
    let framed = vec![
        text(0, "Before", tag + 1),
        text(1, "<sys>What now?</sys>", tag + 2),
    ];
    let marked = vec![
        text(0, "[Request interrupted by user]\n", tag + 3),
        text(1, "Go on", tag + 4),
    ];
    let called = ToolPart::new(
        "call-extra",
        "echo",
        json!({"sample": true}),
        ToolStatus::Completed,
    );
    let called = called
        .with_output(OUTPUT)
        .with_output_bytes(OUTPUT.len() as u64);
    let called = vec![
        text(0, "Looking", tag + 5),
        Part::new("1", PartBody::Tool(called)).with_tag(tag + 6),
    ];
    let call = json!({"tool_call_id": "call-extra", "call_key": CALL_KEY,
        "call_carrier": "thalamus-harness"});
    let mut attributed = call.clone();
    attributed["indeterminate"] = json!(false);
    let mut called = message(
        first + 2,
        tag + 4,
        Role::Assistant,
        called,
        json!({"part_orders": [{"part": "0", "order": 0}, {"part": "1", "order": 1}],
            "tool_calls": [attributed], "tool_times": [call]}),
    );
    called.results_inline = true;
    vec![
        message(
            first,
            tag,
            Role::User,
            framed,
            json!({"host_frames": [{"part": 1, "code": "claude_code_mid_turn",
                "head_bytes": 5, "tail_bytes": 6}]}),
        ),
        message(
            first + 1,
            tag + 2,
            Role::User,
            marked,
            json!({"host_parts": [{"part": "0", "host_code": "interrupted"}]}),
        ),
        called,
    ]
}

/// The app's route: the chat's owner asks, not its compaction provider.
fn app(chat: &Chat) -> Binding {
    let mut app = chat.binding.clone();
    app.role_versions = None;
    app.principal = owner().principal;
    app
}

async fn ask(moved: &Moved, history: bool, mut request: Value) -> Result<Value, Refusal> {
    request["include_sealed"] = json!(true);
    let (runner, app) = (&moved.chat.runner, app(&moved.chat));
    let answer = async {
        match history {
            true => runner.history(&app, &request).await,
            false => runner.read(&app, &request).await,
        }
    };
    let answer = crate::runner::recovery_reads::LOCAL_BODIES
        .scope((), answer)
        .await?;
    Ok(serde_json::from_str(&answer).unwrap())
}

async fn rows(moved: &Moved, history: bool, request: Value) -> Vec<Value> {
    let page = ask(moved, history, request.clone())
        .await
        .unwrap_or_else(|refusal| panic!("{request}: {refusal:?}"));
    let rows = page["messages"].as_array().unwrap().clone();
    assert_eq!(rows.len(), moved.messages.len(), "{request}");
    rows
}

/// Every string of `value` that names a part, with the path of the member that holds it. A member
/// `part` with a number is a block's position and no name.
fn names(value: &Value, path: &str, found: &mut Vec<(String, String)>) {
    match value {
        Value::Object(members) => {
            for (name, value) in members {
                let path = format!("{path}.{name}");
                match (name.as_str(), value) {
                    ("part", Value::String(part)) => found.push((path, part.clone())),
                    ("part_keys", Value::Array(keys)) => {
                        let keys = keys.iter().map(|key| key.as_str().unwrap().to_owned());
                        found.extend(keys.map(|key| (path.clone(), key)));
                    }
                    _ => names(value, &path, found),
                }
            }
        }
        Value::Array(items) => {
            for item in items {
                names(item, &format!("{path}[]"), found);
            }
        }
        _ => {}
    }
}

/// Assert that every name in `rows` is one of an existing block, and that exactly the members
/// `expected` have names.
fn assert_named(case: &str, rows: &[Value], blocks: &[usize], expected: &[&str]) {
    let mut members = BTreeSet::new();
    for (row, blocks) in rows.iter().zip(blocks) {
        let mut found = Vec::new();
        names(row, "", &mut found);
        let message = row["ordinal"].as_u64().unwrap() - 1;
        for (member, name) in found {
            let known = (0..*blocks).any(|block| {
                let own = format!("m{message}#{block}");
                name == own
                    || ["head", "tail"]
                        .iter()
                        .any(|edge| name == format!("{own}#host_frame:{edge}"))
            });
            assert!(
                known,
                "{case}: {member} of message {} says {name}",
                message + 1
            );
            members.insert(member);
        }
    }
    let expected: BTreeSet<_> = expected.iter().map(|member| member.to_string()).collect();
    assert_eq!(members, expected, "{case}");
}

fn request(mode: &str) -> Value {
    json!({"from_ordinal": 1, "limit": 100, "media": mode})
}

/// Whether `harness` serves this mode for its own rows. Antigravity's runner doesn't declare
/// references.
fn serves(harness: &str, mode: &str) -> bool {
    mode != "media_refs" || crate::runner::declares_group(harness, "media_refs")
}

#[tokio::test]
async fn every_member_of_a_closed_row_has_the_same_name_for_a_part() {
    for harness in HARNESSES {
        let moved = sealed_chat(harness, framed_marked_and_called).await;
        let stored = rows(&moved, false, request("blocks")).await;
        let blocks: Vec<_> = stored
            .iter()
            .map(|row| row["message"]["content"].as_array().unwrap().len())
            .collect();
        for mode in MODES {
            for history in [false, true] {
                let mut request = request(mode);
                if !history {
                    request["include_display_facts"] = json!(true);
                    if mode == "media_refs" {
                        request["tool_media"] = json!("refs");
                    }
                }
                let case = format!("{harness}, {request}");
                if !serves(harness, mode) {
                    let refused = ask(&moved, history, request).await.unwrap_err();
                    assert_eq!(refused.code, "invalid_params", "{case}");
                    continue;
                }
                let mut expected = Vec::new();
                if !history {
                    expected.extend([".host_parts[].part", ".part_orders[].part"]);
                }
                if mode != "inline" {
                    expected.push(".part_digests[].part");
                }
                if ["media_refs", "descriptors"].contains(&mode) {
                    expected.push(".message.content[].part");
                }
                let rows = rows(&moved, history, request).await;
                assert_named(&case, &rows, &blocks, &expected);
            }
        }

        let display = json!({"from_ordinal": 1, "limit": 100, "form": "display"});
        let shown = rows(&moved, true, display).await;
        assert_named(
            harness,
            &shown,
            &blocks,
            &[".part_keys", ".row.parts[].part"],
        );
        // The harness's own words stay apart from the person's.
        let [framed, marked, _] = &shown[shown.len() - 3..] else {
            unreachable!()
        };
        let marks = |row: &Value| -> Vec<(String, bool, Value)> {
            let parts = row["row"]["parts"].as_array().unwrap().iter();
            parts
                .map(|part| {
                    let name = part["part"].as_str().unwrap();
                    let block = name.split_once('#').unwrap().1.to_owned();
                    (block, part["host"] == true, part["text"].clone())
                })
                .collect()
        };
        let part = |name: &str, host, text: &str| (name.to_owned(), host, json!(text));
        assert_eq!(
            marks(framed),
            [
                part("0", false, "Before"),
                part("1#host_frame:head", true, "<sys>"),
                part("1", false, "What now?"),
                part("1#host_frame:tail", true, "</sys>"),
            ],
            "{harness}"
        );
        assert_eq!(
            marks(marked),
            [
                part("0", true, "[Request interrupted by user]\n"),
                part("1", false, "Go on"),
            ],
            "{harness}"
        );
    }
}

/// The sealed names are those of the file. Beside this test, the samples `session-entries.sealed`
/// hold the provider's answers byte for byte.
#[tokio::test]
async fn the_compaction_provider_still_gets_the_positions_of_blocks() {
    for harness in HARNESSES {
        let moved = sealed_chat(harness, framed_marked_and_called).await;
        let request = json!({"select": {"by": "after", "limit": moved.messages.len()},
            "detail": "full"});
        let page = moved
            .chat
            .runner
            .compaction_serve(&moved.chat.binding, "session.entries", request)
            .await
            .unwrap();
        let entries = page["entries"].as_array().unwrap();
        assert_eq!(entries.len(), moved.messages.len(), "{harness}");
        for (entry, message) in entries.iter().zip(&moved.messages) {
            let stored = normalize(message.clone()).unwrap().entry;
            assert_eq!(entry["digest"], json!(stored.digest), "{harness}");
            for (part, stored) in entry["parts"].as_array().unwrap().iter().zip(&stored.parts) {
                let id = part["id"].as_str().unwrap();
                assert!(id.parse::<usize>().is_ok(), "{harness}: {id}");
                assert_eq!(id, stored.id, "{harness}");
                assert_eq!(part["digest"], json!(stored.digest), "{harness}");
            }
        }
        // This provider didn't declare that it knows the harness's marks and frames, so the answer
        // leaves them out. Before that, the entries have them too.
        let (runner, reference) = (&moved.chat.runner, &moved.chat.reference);
        let entries = runner.closed_entries(reference, &moved.border, 1, |_| false);
        let entries = json!(entries.await.unwrap());
        let stored = moved.messages.iter().cloned();
        let stored: Vec<_> = stored.map(|m| normalize(m).unwrap().entry).collect();
        assert_eq!(entries, json!(stored), "{harness}");
        let last = entries.as_array().unwrap().len() - 1;
        assert_eq!(entries[last - 1]["host_parts"][0]["part"], "0", "{harness}");
        assert_eq!(
            entries[last - 2]["host_frames"][0]["part"],
            "1",
            "{harness}"
        );
    }
}

/// The block of `row` that `name` names, by the names that the row itself lists.
fn block_named<'a>(row: &'a Value, name: &Value) -> &'a Value {
    let mut listed = row["part_digests"].as_array().unwrap().iter();
    let at = listed.position(|part| part["part"] == *name).unwrap();
    &row["message"]["content"][at]
}

#[tokio::test]
async fn a_picture_and_a_result_open_by_the_names_that_a_row_gave() {
    for harness in HARNESSES {
        let moved = sealed_chat(harness, framed_marked_and_called).await;
        let limits = json!({"arguments_bytes": 100, "result_bytes": 16, "error_result_bytes": 16});
        let shown = json!({"from_ordinal": 1, "limit": 100, "form": "display", "limits": limits});
        let shown = rows(&moved, true, shown).await;
        for mode in ["media_refs", "descriptors"] {
            if !serves(harness, mode) {
                continue;
            }
            let read = rows(&moved, false, request(mode)).await;

            let picture = shown[0]["row"]["parts"].as_array().unwrap().iter();
            let mut picture = picture.filter(|part| part["type"] == "file");
            let picture = picture.next().unwrap();
            assert_eq!(picture["part"], "m0#1", "{harness}");
            let block = block_named(&read[0], &picture["part"]);
            assert_eq!(block["type"], "media_ref", "{harness}, {mode}: {block}");
            assert_eq!(block["part"], picture["part"], "{harness}");
            assert_eq!(block["sha256"], picture["media"]["sha256"], "{harness}");
            let media = json!({"sha256": block["sha256"], "offset": 0, "length": 1024});
            let app = app(&moved.chat);
            let media = moved.chat.runner.media_read(&app, &media);
            let media = crate::runner::recovery_reads::LOCAL_BODIES
                .scope((), media)
                .await
                .unwrap();
            assert_eq!(media["data"], PNG, "{harness}");
            assert_eq!(media["size"], STANDARD.decode(PNG).unwrap().len());
        }
        let read = rows(&moved, false, request("descriptors")).await;
        let (last, whole) = (shown.last().unwrap(), read.last().unwrap());
        let result = &last["row"]["parts"][2];
        let number = last["ordinal"].as_u64().unwrap() - 1;
        assert_eq!(result["part"], format!("m{number}#2"), "{harness}");
        assert_eq!(result["truncated"], true, "{harness}: {result}");
        let block = block_named(whole, &result["part"]);
        assert_eq!(block["output"]["text"], OUTPUT, "{harness}");
    }
}

/// A tag read finds the harness's mark by the name that its entry has, and its own `part` stays a
/// number.
#[tokio::test]
async fn a_tag_read_of_a_closed_message_names_its_parts_like_the_other_reads() {
    let mut asked = 0;
    for harness in HARNESSES {
        if !crate::runner::declares_group(harness, "tag_read") {
            continue;
        }
        asked += 1;
        let moved = sealed_chat(harness, framed_marked_and_called).await;
        let marked = &moved.messages[moved.messages.len() - 2];
        for (part, host) in [(0, json!("interrupted")), (1, Value::Null)] {
            let request = json!({"tag": marked.entry.parts[part].tag, "call_key": CALL_KEY});
            let app = app(&moved.chat);
            let answer = moved.chat.runner.read(&app, &request);
            let answer = crate::runner::recovery_reads::LOCAL_BODIES
                .scope((), answer)
                .await
                .unwrap_or_else(|refusal| panic!("{harness}, {request}: {refusal:?}"));
            let answer: Value = serde_json::from_str(&answer).unwrap();
            assert_eq!(answer["part"], part, "{harness}");
            assert_eq!(answer["host_code"], host, "{harness}: {answer}");
            let entry = std::slice::from_ref(&answer["entry"]);
            assert_named(harness, entry, &[2], &[".host_parts[].part"]);
        }
    }
    assert!(asked >= 3);
}

/// Descriptors leave payloads out. A call id isn't one, so this message is too large even so. The
/// page before it ends there, and only the message itself is refused.
#[tokio::test]
async fn a_message_too_large_for_descriptors_is_refused_by_its_number() {
    let too_large = |first, tag| {
        let id = "c".repeat(3_300_000);
        let call = ToolPart::new(&id, "echo", json!({}), ToolStatus::Error);
        let parts = vec![Part::new("0", PartBody::Tool(call)).with_tag(tag + 1)];
        let call = json!({"tool_call_id": id, "call_carrier": "thalamus-harness"});
        let mut attributed = call.clone();
        attributed["indeterminate"] = json!(false);
        let facts = json!({"tool_calls": [attributed], "tool_times": [call]});
        vec![message(first, tag, Role::Assistant, parts, facts)]
    };
    let moved = sealed_chat(OPENCODE2, too_large).await;
    let last = moved.messages.len() as u64;
    let read = |from: u64| {
        ask(
            &moved,
            false,
            json!({"from_ordinal": from, "limit": 100, "media": "descriptors"}),
        )
    };
    let page = read(1).await.unwrap();
    assert_eq!(page["messages"].as_array().unwrap().len() as u64, last - 1);
    assert_eq!(page["next_from_ordinal"], last);
    let refused = read(last).await.unwrap_err();
    assert_eq!(refused.code, "reply_too_large");
    let detail = refused.detail.unwrap();
    assert_eq!(detail["subject"]["ordinal"], last, "{detail}");
    assert_eq!(detail["subject"]["kind"], "message", "{detail}");
}
