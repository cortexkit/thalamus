use super::super::{message_hash, Journal};
use super::*;
use serde_json::json;

fn text(text: &str) -> Value {
    json!({"type": "text", "text": text})
}

/// The row Claude Code 2.1.318 writes when a turn is stopped, as its session files hold
/// it (`claude_code/fixtures/session-2.1.318.jsonl`): no `promptSource`, one text block.
fn interrupt(uuid: &str, marker: &str) -> Value {
    json!({"parentUuid": "p", "isSidechain": false, "promptId": "q", "type": "user",
        "uuid": uuid, "timestamp": "2026-11-06T00:14:50.999Z", "userType": "external",
        "entrypoint": "sdk-cli", "sessionId": "s", "version": "2.1.318",
        "message": {"role": "user", "content": [text(marker)]}})
}

/// A person's prompt row as Claude Code writes it for a stdin prompt: string content, as
/// the host sends text with no files (`stream::prompt_line`), and a `promptSource`.
fn prompt(uuid: &str, said: &str) -> Value {
    json!({"parentUuid": "p", "isSidechain": false, "promptId": "q", "type": "user",
        "uuid": uuid, "timestamp": "2026-11-06T00:14:50.290Z", "permissionMode": "dontAsk",
        "promptSource": "sdk", "turnOrigin": "sdk", "userType": "external",
        "entrypoint": "sdk-cli", "sessionId": "s", "version": "2.1.318",
        "message": {"role": "user", "content": said}})
}

fn answer(id: &str, said: &str) -> Value {
    json!({"type": "assistant", "uuid": format!("a-{id}"),
        "message": {"id": id, "role": "assistant", "model": "claude-haiku-5-5",
            "content": [text(said)]}})
}

fn blob(message: &Value) -> Value {
    json!({"type": "api-request-blob", "hash": message_hash(message), "message": message})
}

fn request(id: &str, tail: &[&Value]) -> Value {
    json!({"type": "api-request", "id": id, "base": null, "keep": 0,
        "tail": tail.iter().map(|m| message_hash(m)).collect::<Vec<_>>()})
}

fn user(content: Value) -> Value {
    json!({"role": "user", "content": content})
}

/// A journal over a session file holding `lines`, read through, and the ids of its
/// entries: the newest request's messages.
fn journal(dir: &tempfile::TempDir, lines: &[Value], rules: u32) -> (Journal, Vec<String>) {
    let file = crate::claude_code::process::session_file(
        &dir.path().join("sessions").join("s"),
        std::path::Path::new("/work/project"),
        uuid::Uuid::nil(),
    );
    std::fs::create_dir_all(file.parent().unwrap()).unwrap();
    let text: String = lines.iter().map(|line| line.to_string() + "\n").collect();
    std::fs::write(&file, text).unwrap();
    let mut journal = Journal::for_session(&file, rules);
    journal.refresh().unwrap();
    let mids = journal
        .entries(false)
        .unwrap()
        .into_iter()
        .map(|entry| entry.mid)
        .collect();
    (journal, mids)
}

fn coded(index: usize, code: &'static str) -> HostBlock {
    HostBlock {
        index,
        code: Some(code),
    }
}

fn safety_companion(said: &str) -> Value {
    json!({"type": "user", "uuid": "n1", "timestamp": "2026-11-06T00:14:51.000Z",
        "isSidechain": false, "isMeta": true, "turnCompanion": true,
        "refusedMessageId": "msg_refused", "message": user(json!(said))})
}

/// The main-thread answer a safety classifier stopped, which [`safety_companion`] names:
/// reasoning alone, so Claude Code leaves it out of later requests and the note merges
/// with the user rows around it, as the blob cases below need.
fn refused_answer() -> Value {
    json!({"type": "assistant", "uuid": "a-refused", "isSidechain": false,
        "message": {"id": "msg_refused", "role": "assistant", "model": "claude-haiku-5-5",
            "stop_reason": "refusal",
            "content": [{"type": "thinking", "thinking": "", "signature": "s"}]}})
}

/// The note counts only on the row whose `refusedMessageId` names the refused answer just
/// before it (llm-runner §4.7): the same row naming any other answer is no note.
#[test]
fn a_safety_stop_note_names_the_refused_answer_before_it() {
    let companion = safety_companion(host_codes::SAFETY_STOP_NOTE_TEXT);
    let codes = |companion: &Value| {
        let dir = tempfile::tempdir().unwrap();
        let lines = [prompt("p", "go"), refused_answer(), companion.clone()];
        let (journal, _) = journal(&dir, &lines, 0);
        journal.host_rows.values().copied().collect::<Vec<_>>()
    };
    assert_eq!(codes(&companion), [host_codes::SAFETY_STOP_NOTE]);
    let mut other = companion.clone();
    other["refusedMessageId"] = json!("msg_other");
    assert!(codes(&other).is_empty());
}

#[test]
fn a_wrapped_safety_note_continues_only_its_refused_turn() {
    let note = host_codes::SAFETY_STOP_NOTE_TEXT;
    let wire = format!("<system-reminder>\n{note}\n</system-reminder>");
    let wrapped = user(json!([text(&wire)]));
    let display_notice = json!({"type": "system", "subtype": "informational",
        "isSidechain": false, "parentUuid": "a-refused", "uuid": "display",
        "content": "Fable 5.2's safeguards stopped the response above · continuing once with that noted"});
    let mut companion = safety_companion(note);
    companion["ownNote"] = json!(true);
    companion["parentUuid"] = json!("display");
    let mut wrong_refusal = companion.clone();
    wrong_refusal["refusedMessageId"] = json!("msg_other");
    let mut no_own_note = companion.clone();
    no_own_note.as_object_mut().unwrap().remove("ownNote");
    for (native, later, expected) in [
        (companion.clone(), None, true),
        (wrong_refusal, None, false),
        (no_own_note, None, false),
        (prompt("p", &wire), None, false),
        (companion, Some(prompt("later", &wire)), false),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let mut lines = vec![
            refused_answer(),
            display_notice.clone(),
            native,
            blob(&wrapped),
        ];
        lines.extend(later);
        lines.push(request("retry", &[&wrapped]));
        let (journal, mids) = journal(&dir, &lines, 0);
        assert_eq!(mids.len(), 1);
        let facts = journal.entry_facts(&mids[0]).unwrap();
        assert_eq!(facts.continues_turn, expected, "{lines:?}");
        let parts = journal.host_blocks(&mids[0]).unwrap();
        assert_eq!(
            parts,
            expected
                .then_some(coded(0, host_codes::SAFETY_STOP_NOTE))
                .as_slice()
        );
    }
}

#[test]
fn a_safety_stop_note_needs_exact_whole_text_and_native_companion_fields() {
    for note in host_codes::SAFETY_STOP_NOTE_TEXTS {
        let row = safety_companion(note);
        assert_eq!(host_row(&row), Some("safety_stop_note"));
        assert_eq!(host_row(&prompt("p", note)), None);
        for (field, value) in [
            ("isMeta", json!(false)),
            ("turnCompanion", json!(false)),
            ("refusedMessageId", Value::Null),
            ("refusedMessageId", json!("")),
            ("refusedMessageId", json!(42)),
            ("promptSource", json!("sdk")),
        ] {
            let mut near = row.clone();
            near[field] = value;
            assert_eq!(host_row(&near), None, "{near}");
        }
        for content in [
            json!(format!("prefix {note}")),
            json!(format!("{note}\n")),
            json!(format!("{note} suffix")),
            json!([text("other block"), text(note)]),
        ] {
            let mut near = row.clone();
            near["message"]["content"] = content;
            assert_eq!(host_row(&near), None, "{near}");
        }
    }
}

#[test]
fn a_safety_stop_note_retains_its_origin_through_rows_blobs_and_trimmed_blobs() {
    use super::super::{compaction_tests as fixture, marker, unhex, Source};

    let dir = tempfile::tempdir().unwrap();
    let note = host_codes::SAFETY_STOP_NOTE_TEXT;
    let direct = user(json!(note));
    let row = safety_companion(note);
    let (read, mids) = journal(
        &dir,
        &[refused_answer(), row.clone(), request("r1", &[&direct])],
        0,
    );
    assert_eq!(
        read.host_blocks(&mids[0]).unwrap(),
        [coded(0, "safety_stop_note")]
    );

    let merged = user(json!([
        text("before\n"),
        text(&format!("{note}\n")),
        text("after")
    ]));
    let mut lines = vec![
        prompt("p1", "before"),
        refused_answer(),
        row.clone(),
        prompt("p2", "after"),
        blob(&merged),
        request("r1", &[&merged]),
    ];
    let (read, mids) = journal(&dir, &lines, 0);
    assert_eq!(
        read.host_blocks(&mids[0]).unwrap(),
        [coded(1, "safety_stop_note")]
    );
    // Another stretch can reproduce the exact same request hash with a person's words.
    lines.extend([
        answer("msg_1", "ok"),
        prompt("p3", "before"),
        prompt("p4", note),
        prompt("p5", "after"),
    ]);
    let (read, mids) = journal(&dir, &lines, 0);
    assert_eq!(read.host_blocks(&mids[0]).unwrap(), []);

    // Give the trimmed source a traceable blob. No code is inferred when the
    // source rows were skipped, as happens to the first user run after compaction.
    let mut with_marker = fixture::merged(fixture::MARKER, "after the marker\n");
    with_marker["content"]
        .as_array_mut()
        .unwrap()
        .push(text(note));
    let trimmed = user(json!([text("after the marker\n"), text(note)]));
    let lines = [
        prompt("m1", fixture::MARKER),
        prompt("m2", marker::CAVEAT),
        prompt("m3", &marker::command_record(fixture::MARKER)),
        prompt("m4", marker::COMPACTED),
        prompt("p", "after the marker"),
        refused_answer(),
        row,
        blob(&with_marker),
        request("r1", &[&trimmed]),
    ];
    let (read, mids) = journal(&dir, &lines, 0);
    let hash = unhex(&message_hash(&trimmed)).unwrap();
    assert!(matches!(
        read.index.message(&hash).unwrap().source,
        Source::Trimmed { skip: 4, .. }
    ));
    assert_eq!(
        read.host_blocks(&mids[0]).unwrap(),
        [coded(1, "safety_stop_note")]
    );
}

#[test]
fn compaction_interrupts_name_the_same_journal_blocks_as_reads_standalone_and_merged() {
    use cortexkit_role_llm_runner::read::HostPart;
    for (marker, code) in [
        (INTERRUPTED_MARKER, host_codes::INTERRUPTED),
        (
            INTERRUPTED_FOR_TOOL_USE_MARKER,
            host_codes::INTERRUPTED_FOR_TOOL_USE,
        ),
    ] {
        for merged in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let marker_text = if merged {
                format!("{marker}\n")
            } else {
                marker.to_owned()
            };
            let mut blocks = vec![text("start long\n"), text(&marker_text)];
            let mut lines = vec![prompt("p1", "start long"), interrupt("i1", marker)];
            if merged {
                blocks.push(text("the person's later words"));
                lines.push(prompt("p2", "the person's later words"));
            }
            let stopped = user(json!(blocks));
            let reply = json!({"role": "assistant", "content": [text("ok")]});
            let longer = format!("The person quoted {marker} in a longer block.");
            let typed = user(json!(longer));
            lines.extend([
                blob(&stopped),
                answer("msg1", "ok"),
                prompt("p3", &longer),
                request("r1", &[&stopped, &reply, &typed]),
            ]);
            for line in &mut lines {
                if line.get("timestamp").is_none() {
                    line["timestamp"] = json!("2026-11-06T00:14:51.000Z");
                }
            }
            let (journal, mids) = journal(&dir, &lines, 0);
            let read: Vec<_> = journal
                .host_blocks(&mids[0])
                .unwrap()
                .into_iter()
                .map(|block| {
                    HostPart::new(block.index.to_string()).with_host_code(block.code.unwrap())
                })
                .collect();
            assert_eq!(read, [HostPart::new("1").with_host_code(code)]);
            assert!(
                journal.host_blocks(&mids[2]).unwrap().is_empty(),
                "a longer typed block is not a marker"
            );
            let rows = journal.transcript(false, None).unwrap().unwrap();
            let original = serde_json::to_vec(&rows[0]["message"]).unwrap();
            let mut known = crate::neutral::Known::default();
            known.host_parts.insert(
                mids[0].clone(),
                crate::neutral::claude_code::interrupt_parts(read.clone()),
            );
            let marked = crate::neutral::claude_code::entries(&rows, 1, &known).unwrap();
            let legacy =
                crate::neutral::claude_code::entries(&rows, 1, &crate::neutral::Known::default())
                    .unwrap();
            assert_eq!(
                serde_json::to_value(&marked[0].host_parts).unwrap(),
                serde_json::to_value(&read).unwrap()
            );
            assert_eq!(marked[0].host_parts[0].part, marked[0].parts[1].id);
            assert_eq!(marked[0].digest, legacy[0].digest);
            assert_eq!(marked[0].parts, legacy[0].parts);
            assert_eq!(serde_json::to_vec(&rows[0]["message"]).unwrap(), original);
            assert_eq!(
                crate::neutral::host_parts_as_declared(&marked, false).as_ref(),
                legacy.as_slice()
            );
        }
    }
}

#[test]
fn compaction_keeps_image_notes_and_other_host_words_for_the_summarizer() {
    use cortexkit_role_llm_runner::read::HostPart;
    let dir = tempfile::tempdir().unwrap();
    let folder = dir.path().join("sessions").join("s");
    let saved = format!(
        "{}/tmp/claude-999/-work-project/s/images/1.png",
        folder.display()
    );
    let image = json!({"type": "image", "source": {"type": "base64", "media_type": "image/png", "data": "iVBORw0KGgo="}});
    let photo = user(json!([image, text(&format!("[Image: source: {saved}]"))]));
    let row = json!({"type": "user", "uuid": "m1", "promptSource": "sdk", "message": photo, "timestamp": "2026-11-06T00:14:51.000Z"});
    let mut request = request("r1", &[&photo]);
    request["timestamp"] = json!("2026-11-06T00:14:51.000Z");
    let (journal, mids) = journal(&dir, &[row, request], 0);
    let read: Vec<_> = journal
        .host_blocks(&mids[0])
        .unwrap()
        .into_iter()
        .map(|block| HostPart::new(block.index.to_string()))
        .collect();
    assert_eq!(read, [HostPart::new("1")], "reads mark the image note");
    let mut known = crate::neutral::Known::default();
    known.host_parts.insert(
        mids[0].clone(),
        crate::neutral::claude_code::interrupt_parts(read),
    );
    let rows = journal.transcript(false, None).unwrap().unwrap();
    let compact = crate::neutral::claude_code::entries(&rows, 1, &known).unwrap();
    assert!(compact[0].host_parts.is_empty());
    assert_eq!(compact[0].role, cortexkit_role_compaction::read::Role::User);
    assert!(
        !compact[0].parts.is_empty(),
        "the attached image remains a turn"
    );
    assert!(crate::neutral::claude_code::interrupt_parts(vec![
        HostPart::new("0").with_host_code(NO_VISIBLE_OUTPUT)
    ])
    .is_empty());
}

/// The markers are Claude Code 2.1.318's bytes, read from its binary and its session
/// files: no line feed after either. Their codes are the contract's.
#[test]
fn the_markers_are_claude_codes_own_bytes() {
    assert_eq!(INTERRUPTED_MARKER, "[Request interrupted by user]");
    assert_eq!(
        INTERRUPTED_FOR_TOOL_USE_MARKER,
        "[Request interrupted by user for tool use]"
    );
    let fixture = include_str!("../../fixtures/session-2.1.318.jsonl");
    let rows: Vec<&'static str> = fixture
        .lines()
        .filter_map(|line| host_row(&serde_json::from_str(line).unwrap()))
        .collect();
    assert_eq!(
        rows,
        [host_codes::INTERRUPTED],
        "the recorded session's one stop"
    );
    assert_eq!(host_codes::INTERRUPTED, "interrupted");
    assert_eq!(
        host_codes::INTERRUPTED_FOR_TOOL_USE,
        "interrupted_for_tool_use"
    );
}

/// Only Claude Code's own interrupt row is one: never a person's prompt holding the same
/// text, and never a text that differs by a character.
#[test]
fn an_interrupt_row_is_claude_codes_one_block_row_and_nothing_like_it() {
    assert_eq!(
        host_row(&interrupt("i", INTERRUPTED_MARKER)),
        Some(host_codes::INTERRUPTED)
    );
    assert_eq!(
        host_row(&interrupt("i", INTERRUPTED_FOR_TOOL_USE_MARKER)),
        Some(host_codes::INTERRUPTED_FOR_TOOL_USE)
    );
    // The person typing the marker: a prompt row, whatever its content's form.
    assert_eq!(host_row(&prompt("p", INTERRUPTED_MARKER)), None);
    let mut typed = prompt("p", "");
    typed["message"]["content"] = json!([text(INTERRUPTED_MARKER)]);
    assert_eq!(host_row(&typed), None);
    // Near misses, character for character.
    for near in [
        "[Request interrupted by user]\n",
        "[Request interrupted by user] ",
        " [Request interrupted by user]",
        "[request interrupted by user]",
        "[Request interrupted by user for tool use",
        "[Request interrupted by user for tool use]\n",
        "[Request interrupted by user]\n[Request interrupted by user]",
    ] {
        assert_eq!(host_row(&interrupt("i", near)), None, "{near:?}");
    }
    // A row of another shape.
    let mut string = interrupt("i", "");
    string["message"]["content"] = json!(INTERRUPTED_MARKER);
    let mut two = interrupt("i", INTERRUPTED_MARKER);
    two["message"]["content"] = json!([text(INTERRUPTED_MARKER), text("more")]);
    let mut member = interrupt("i", INTERRUPTED_MARKER);
    member["message"]["content"][0]["citations"] = json!([]);
    let mut meta = interrupt("i", INTERRUPTED_MARKER);
    meta["isMeta"] = json!(true);
    let mut result = interrupt("i", INTERRUPTED_MARKER);
    result["toolUseResult"] = json!("x");
    let mut assistant = interrupt("i", INTERRUPTED_MARKER);
    assistant["message"]["role"] = json!("assistant");
    for row in [string, two, member, meta, result, assistant] {
        assert_eq!(host_row(&row), None, "{row}");
    }
}

/// Claude Code's merge of consecutive user messages, as its binary does it: a line feed
/// where one message's text meets the next one's, and tool results first.
#[test]
fn merging_adds_a_line_feed_at_a_text_seam_and_moves_tool_results_first() {
    let result = json!({"type": "tool_result", "tool_use_id": "t", "content": "x"});
    let image = json!({"type": "image", "source": {"type": "base64", "media_type": "image/png", "data": "AA=="}});
    let merged = |messages: Vec<(u8, Vec<Value>)>| merged(messages);
    assert_eq!(
        merged(vec![
            (0, vec![text("a")]),
            (1, vec![text(INTERRUPTED_MARKER)])
        ]),
        vec![(0, text("a\n")), (1, text(INTERRUPTED_MARKER))]
    );
    assert_eq!(
        merged(vec![
            (0, vec![text("a")]),
            (1, vec![text(INTERRUPTED_MARKER)]),
            (2, vec![text("b")])
        ]),
        vec![
            (0, text("a\n")),
            (1, text(&format!("{INTERRUPTED_MARKER}\n"))),
            (2, text("b"))
        ]
    );
    assert_eq!(
        merged(vec![
            (0, vec![result.clone()]),
            (1, vec![text(INTERRUPTED_FOR_TOOL_USE_MARKER)])
        ]),
        vec![
            (0, result.clone()),
            (1, text(INTERRUPTED_FOR_TOOL_USE_MARKER))
        ]
    );
    // No seam after a non-text block; a later message's tool results go first.
    assert_eq!(
        merged(vec![
            (0, vec![text("a"), image.clone()]),
            (1, vec![text("b"), result.clone()])
        ]),
        vec![(1, result), (0, text("a")), (0, image), (1, text("b"))]
    );
    assert_eq!(
        merged(vec![(0, vec![text("only")])]),
        vec![(0, text("only"))]
    );
}

/// A block is a marker only where its row was an interrupt row and its text is the
/// marker, alone or with a merge's line feed; the same text from any other row is not.
#[test]
fn only_a_block_from_an_interrupt_row_holding_its_marker_is_marked() {
    let blocks = [
        text(INTERRUPTED_MARKER),
        text(INTERRUPTED_MARKER),
        text(&format!("{INTERRUPTED_MARKER}\n")),
        text(&format!("{INTERRUPTED_MARKER}\n\n")),
        text("said"),
    ];
    let origins = [
        None,
        Some(host_codes::INTERRUPTED),
        Some(host_codes::INTERRUPTED),
        Some(host_codes::INTERRUPTED),
        Some(host_codes::INTERRUPTED),
    ];
    assert_eq!(
        host_blocks(&blocks, &origins, None, false),
        [
            coded(1, host_codes::INTERRUPTED),
            coded(2, host_codes::INTERRUPTED)
        ]
    );
    // A row's code must name the marker the block holds.
    assert_eq!(
        host_blocks(
            &[text(INTERRUPTED_MARKER)],
            &[Some(host_codes::INTERRUPTED_FOR_TOOL_USE)],
            None,
            false
        ),
        []
    );
}

/// A stopped prompt and Claude Code's interrupt row, sent as rows: the marker is marked
/// with its code, and a person's later prompt of the same text is not.
#[test]
fn a_rows_message_marks_the_interrupt_and_not_the_persons_same_text() {
    let dir = tempfile::tempdir().unwrap();
    let stopped = user(json!([text("start long"), text(INTERRUPTED_MARKER)]));
    // A reply's journal hash covers its role and content only.
    let reply = json!({"role": "assistant", "content": [text("ok")]});
    let typed = user(json!(INTERRUPTED_MARKER));
    let lines = [
        prompt("p1", "start long"),
        interrupt("i1", INTERRUPTED_MARKER),
        answer("msg_1", "ok"),
        prompt("p2", INTERRUPTED_MARKER),
        request("r1", &[&stopped, &reply, &typed]),
    ];
    let (journal, mids) = journal(&dir, &lines, 0);
    assert_eq!(mids.len(), 3);
    assert_eq!(
        journal.host_blocks(&mids[0]).unwrap(),
        [coded(1, host_codes::INTERRUPTED)]
    );
    assert_eq!(journal.host_blocks(&mids[1]).unwrap(), []);
    assert_eq!(
        journal.host_blocks(&mids[2]).unwrap(),
        [],
        "the person's words"
    );
}

/// Claude Code sends a stopped prompt merged with its interrupt row as one blob, the
/// prompt's text ending in a line feed. The blob's marker is traced to the interrupt row;
/// with a later prompt merged after it, the marker carries the merge's line feed and is
/// still the marker. A person's prompt of the marker's text merged the same way is not.
#[test]
fn a_blob_merging_an_interrupt_marks_its_marker_and_never_the_persons_text() {
    let dir = tempfile::tempdir().unwrap();
    let marker_line = format!("{INTERRUPTED_MARKER}\n");
    let stopped = user(json!([text("start long\n"), text(INTERRUPTED_MARKER)]));
    let reply = json!({"role": "assistant", "content": [text("No response requested.")]});
    let then = user(json!([text("again\n"), text(&marker_line), text("go on")]));
    let typed = user(json!([text("first\n"), text(INTERRUPTED_MARKER)]));
    let lines = [
        prompt("p1", "start long"),
        // Claude Code journals the request carrying the prompt before the stop's row.
        json!({"type": "api-request", "id": "r0", "base": null, "keep": 0,
            "tail": [message_hash(&user(json!("start long")))]}),
        interrupt("i1", INTERRUPTED_MARKER),
        blob(&stopped),
        blob(&reply),
        answer("msg_1", "No response requested."),
        prompt("p2", "again"),
        interrupt("i2", INTERRUPTED_MARKER),
        prompt("p3", "go on"),
        blob(&then),
        answer("msg_2", "fine"),
        prompt("p4", "first"),
        prompt("p5", INTERRUPTED_MARKER),
        blob(&typed),
        request("r1", &[&stopped, &reply, &then, &typed]),
    ];
    let (journal, mids) = journal(&dir, &lines, 0);
    assert_eq!(
        journal.host_blocks(&mids[0]).unwrap(),
        [coded(1, host_codes::INTERRUPTED)]
    );
    assert_eq!(journal.host_blocks(&mids[1]).unwrap(), []);
    assert_eq!(
        journal.host_blocks(&mids[2]).unwrap(),
        [coded(1, host_codes::INTERRUPTED)]
    );
    assert_eq!(
        journal.host_blocks(&mids[3]).unwrap(),
        [],
        "the person's prompt"
    );
}

/// The meta row Claude Code 2.1.318 writes to ask the model again after an answer of
/// reasoning alone, as its session files hold it: string content, `isMeta`, no
/// `promptSource`.
fn asked_again(uuid: &str) -> Value {
    json!({"parentUuid": "p", "isSidechain": false, "promptId": "q", "type": "user",
        "uuid": uuid, "isMeta": true, "turnCompanion": true, "sessionId": "s",
        "version": "2.1.318", "message": {"role": "user", "content": NO_VISIBLE_OUTPUT}})
}

/// Only Claude Code's own meta row asking for visible output is a host row with that code:
/// never a person's prompt of the same words, a row that isn't meta, or words that differ
/// by a character.
#[test]
fn the_ask_for_visible_output_is_claude_codes_meta_row_and_nothing_like_it() {
    assert_eq!(
        NO_VISIBLE_OUTPUT,
        "[Your previous response had no visible output. Please continue and produce a user-visible response.]"
    );
    assert_eq!(host_row(&asked_again("n")), Some(NO_VISIBLE_OUTPUT_CODE));
    assert_eq!(
        marker_code(NO_VISIBLE_OUTPUT, false),
        Some(NO_VISIBLE_OUTPUT_CODE)
    );
    assert_eq!(host_row(&prompt("p", NO_VISIBLE_OUTPUT)), None);
    let mut plain = asked_again("n");
    plain.as_object_mut().unwrap().remove("isMeta");
    let mut listed = interrupt("i", NO_VISIBLE_OUTPUT);
    listed["isMeta"] = json!(true);
    let mut near = asked_again("n");
    near["message"]["content"] = json!(format!("{NO_VISIBLE_OUTPUT}\n"));
    let mut other = asked_again("n");
    other["message"]["content"] = json!("[Something else Claude Code says.]");
    let mut meta_marker = asked_again("n");
    meta_marker["message"]["content"] = json!(INTERRUPTED_MARKER);
    for row in [
        plain,
        interrupt("i", NO_VISIBLE_OUTPUT),
        listed,
        near,
        other,
        meta_marker,
    ] {
        assert_eq!(host_row(&row), None, "{row}");
    }
}

/// An answer of reasoning alone, as a real Claude Code 2.1.318 handles it: it leaves the
/// answer out of its next request and merges its meta row asking for visible output into
/// the prompt's message, the prompt's text ending in a line feed. That block is marked
/// with its code, though the answer's row lies between the two rows merged; the prompt is
/// not. A person's prompt of the same words merged the same way is not marked either.
#[test]
fn claude_codes_ask_for_visible_output_is_marked_and_never_the_persons_words() {
    assert_ask_for_visible_output_origin(asked_again("n1"), NO_VISIBLE_OUTPUT);
}

#[test]
fn claude_codes_wrapped_ask_for_visible_output_needs_its_native_row() {
    let mut row = asked_again("n1");
    row["ownNote"] = json!(true);
    row["version"] = json!("2.1.331");
    let wire = "<system-reminder>\n[Your previous response had no visible output. Please continue and produce a user-visible response.]\n</system-reminder>";
    assert_ask_for_visible_output_origin(row.clone(), wire);
    row["message"]["content"] = json!(wire);
    assert_eq!(host_row(&row), None, "the journal stores the bare note");
    for near in [
        wire.replacen(">\n", ">", 1),
        format!("{wire} "),
        wire.replace("Please", "please"),
    ] {
        assert_eq!(marker_code(&near, true), None, "{near:?}");
    }
}

fn assert_ask_for_visible_output_origin(row: Value, wire: &str) {
    let dir = tempfile::tempdir().unwrap();
    let asked = user(json!([text("think, say nothing\n"), text(wire)]));
    let reply = json!({"role": "assistant", "content": [text("Shown now.")]});
    let typed = user(json!([text("and now?\n"), text(wire)]));
    let lines = [
        prompt("p1", "think, say nothing"),
        json!({"type": "api-request", "id": "r0", "base": null, "keep": 0,
            "tail": [message_hash(&user(json!("think, say nothing")))]}),
        json!({"type": "assistant", "uuid": "a-thought",
            "message": {"id": "msg_thought", "role": "assistant", "model": "claude-haiku-5-5",
                "content": [{"type": "thinking", "thinking": "only thinking", "signature": "s"}]}}),
        row,
        blob(&asked),
        answer("msg_1", "Shown now."),
        prompt("p2", "and now?"),
        prompt("p3", wire),
        blob(&typed),
        request("r1", &[&asked, &reply, &typed]),
    ];
    let (journal, mids) = journal(&dir, &lines, 0);
    assert_eq!(mids.len(), 3);
    assert_eq!(
        journal.host_blocks(&mids[0]).unwrap(),
        [coded(1, NO_VISIBLE_OUTPUT_CODE)]
    );
    assert_eq!(journal.host_blocks(&mids[1]).unwrap(), []);
    assert_eq!(
        journal.host_blocks(&mids[2]).unwrap(),
        [],
        "the person's prompt"
    );
}

/// A blob no merge of the rows around an interrupt reproduces is never traced, so its
/// marker-like text marks nothing.
#[test]
fn a_blob_its_rows_do_not_reproduce_marks_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let elsewhere = user(json!([text("something else\n"), text(INTERRUPTED_MARKER)]));
    let lines = [
        prompt("p1", "start long"),
        interrupt("i1", INTERRUPTED_MARKER),
        blob(&elsewhere),
        request("r1", &[&elsewhere]),
    ];
    let (journal, mids) = journal(&dir, &lines, 0);
    assert_eq!(journal.host_blocks(&mids[0]).unwrap(), []);
}

/// A stop as a real Claude Code 2.1.318 writes it: the request carrying the prompt is
/// journalled before the interrupt row, and the next prompt is merged after the marker,
/// which then ends in the merge's line feed. That marker is marked. The person's later
/// prompt of the marker's own text has the content of the interrupt row standing alone,
/// so the file can't tell the two apart by hash: it is never marked.
#[test]
fn a_persons_prompt_sharing_an_interrupt_rows_content_is_never_marked() {
    let dir = tempfile::tempdir().unwrap();
    let marker_line = format!("{INTERRUPTED_MARKER}\n");
    let merged = user(json!([
        text("start long\n"),
        text(&marker_line),
        text("after the stop")
    ]));
    let reply = json!({"role": "assistant", "content": [text("Plain answer.")]});
    let typed = user(json!(INTERRUPTED_MARKER));
    let lines = [
        prompt("p1", "start long"),
        request("r0", &[&user(json!("start long"))]),
        interrupt("i1", INTERRUPTED_MARKER),
        prompt("p2", "after the stop"),
        blob(&merged),
        request("r1", &[&merged]),
        answer("msg_1", "Plain answer."),
        prompt("p3", INTERRUPTED_MARKER),
        request("r2", &[&merged, &reply, &typed]),
    ];
    let (journal, mids) = journal(&dir, &lines, 0);
    assert_eq!(
        journal.host_blocks(&mids[0]).unwrap(),
        [coded(1, host_codes::INTERRUPTED)]
    );
    assert_eq!(
        journal.host_blocks(&mids[2]).unwrap(),
        [],
        "the person's words"
    );
}

/// A blob two stretches of rows both reproduce, one through Claude Code's interrupt row
/// and one through the person's prompt of the same text, can't be traced: nothing in it
/// is marked.
#[test]
fn a_blob_two_stretches_reproduce_differently_marks_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let alike = user(json!([text("same\n"), text(INTERRUPTED_MARKER)]));
    let reply = json!({"role": "assistant", "content": [text("ok")]});
    let lines = [
        prompt("p1", "same"),
        request("r0", &[&user(json!("same"))]),
        interrupt("i1", INTERRUPTED_MARKER),
        blob(&alike),
        answer("msg_1", "ok"),
        prompt("p2", "same"),
        prompt("p3", INTERRUPTED_MARKER),
        request("r1", &[&alike, &reply]),
    ];
    let (journal, mids) = journal(&dir, &lines, 0);
    assert_eq!(journal.host_blocks(&mids[0]).unwrap(), []);
}

/// A stop during a tool call: Claude Code's result row for the call, then its interrupt
/// row for tool use, sent as rows; the marker is marked with its code, the result is not.
#[test]
fn a_tool_use_interrupt_marks_its_marker_after_the_calls_result() {
    let dir = tempfile::tempdir().unwrap();
    let call = json!({"type": "tool_use", "id": "toolu_1", "name": "echo", "input": {}});
    let result = json!({"type": "tool_result", "tool_use_id": "toolu_1",
        "content": INTERRUPTED_FOR_TOOL_USE_MARKER, "is_error": true});
    let asked = json!({"role": "assistant", "content": [call]});
    let stopped = user(json!([result, text(INTERRUPTED_FOR_TOOL_USE_MARKER)]));
    let lines = [
        json!({"type": "assistant", "uuid": "a1", "message":
            {"id": "msg_1", "role": "assistant", "model": "claude-haiku-5-5", "content": [call]}}),
        json!({"type": "user", "uuid": "r1", "toolUseResult": "Error", "message": user(json!([result]))}),
        interrupt("i1", INTERRUPTED_FOR_TOOL_USE_MARKER),
        request("r1", &[&asked, &stopped]),
    ];
    let (journal, mids) = journal(&dir, &lines, 0);
    assert_eq!(
        journal.host_blocks(&mids[1]).unwrap(),
        [coded(1, host_codes::INTERRUPTED_FOR_TOOL_USE)]
    );
}

/// Image notes a reader keeps are marked, with no code: every note whole on a session that
/// keeps them, and only a shrunk image's size sentence, at its place once the other notes
/// are taken out, on one whose reader takes them out. The person's text before the
/// images is not marked, even when it reads like a note.
#[test]
fn the_image_notes_a_reader_keeps_are_marked() {
    let dir = tempfile::tempdir().unwrap();
    let folder = dir.path().join("sessions").join("s");
    let saved = |n: u32| {
        format!(
            "{}/tmp/claude-999/-work-project/s/images/{n}.png",
            folder.display()
        )
    };
    let image = json!({"type": "image", "source": {"type": "base64", "media_type": "image/png", "data": "iVBORw0KGgo="}});
    let plain = format!("[Image: source: {}]", saved(1));
    let shrunk = format!("[Image: source: {}, original 4032x3024, displayed at 1568x1176. Multiply coordinates by 2.57 to map to original image.]", saved(2));
    let photo = user(json!([
        text(&plain),
        image,
        image,
        text(&plain),
        text(&shrunk)
    ]));
    let row = json!({"type": "user", "uuid": "m1", "promptSource": "sdk", "message": photo});
    let lines = [row, request("r1", &[&photo])];
    let (kept, mids) = journal(&dir, &lines, 0);
    let note = |index| HostBlock { index, code: None };
    assert_eq!(kept.host_blocks(&mids[0]).unwrap(), [note(3), note(4)]);
    let (stripped, mids) = journal(&dir, &lines, 1);
    assert_eq!(stripped.host_blocks(&mids[0]).unwrap(), [note(3)]);
    let served = stripped.bodies(&[mids[0].as_str()]).unwrap();
    assert_eq!(
        served[&mids[0]]["content"][3]["text"],
        "[Image: original 4032x3024, displayed at 1568x1176. Multiply coordinates by 2.57 to map to original image.]"
    );
}

/// A turn stopped right after a tool result: Claude Code writes the result's row, the
/// request it went out in, the interrupt marker's row, its own `No response requested.`
/// answer, and the next prompt (as Claude Code 2.1.336 wrote them in a conformance run).
/// Every later request sends the result and the marker as one message, with no
/// blob naming it: the reader names that message from the two rows on either side of the
/// request, and so does the receiving end of a move.
#[test]
fn a_tool_result_and_the_interrupt_after_its_request_read_as_one_message() {
    let dir = crate::tests::module_data_dir();
    let call = json!({"type": "tool_use", "id": "toolu_1", "name": "submit", "input": {}});
    let result = json!({"type": "tool_result", "tool_use_id": "toolu_1",
        "content": [text("{\"answer\":\"done\"}")]});
    let asked = user(json!("go"));
    let called = json!({"role": "assistant", "content": [call.clone()]});
    let returned = user(json!([result.clone()]));
    let merged = user(json!([result.clone(), text(INTERRUPTED_MARKER)]));
    let no_response = json!({"role": "assistant", "content": [text("No response requested.")]});
    let next = user(json!("next"));
    let lines = [
        prompt("p1", "go"),
        request("q1", &[&asked]),
        json!({"type": "assistant", "uuid": "a1", "requestRef": "q1",
            "message": {"id": "msg_1", "role": "assistant", "model": "claude-haiku-5-5",
                "content": [call]}}),
        json!({"type": "user", "uuid": "r1", "message": returned}),
        request("q2", &[&asked, &called, &returned]),
        interrupt("i1", INTERRUPTED_MARKER),
        json!({"type": "assistant", "uuid": "a2", "isSidechain": false,
            "message": {"id": "synthetic-1", "role": "assistant", "model": "<synthetic>",
                "content": [text("No response requested.")]}}),
        prompt("p2", "next"),
        request("q3", &[&asked, &called, &merged, &no_response, &next]),
    ];
    let (_, mids) = journal(&dir, &lines, 0);
    assert_eq!(
        mids.len(),
        5,
        "every message of the newest request is named"
    );
    let file = crate::claude_code::process::session_file(
        &dir.path().join("sessions").join("s"),
        std::path::Path::new("/work/project"),
        uuid::Uuid::nil(),
    );
    let verified = super::super::move_verify::verify(
        std::fs::File::open(&file).unwrap(),
        dir.path(),
        Some(&mids[2]),
    )
    .unwrap();
    assert!(verified, "a move's receiver finds the merged message too");
}
