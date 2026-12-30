use super::*;
use std::io::Write;

const SESSION: &str = include_str!("../fixtures/session-2.1.318.jsonl");
const WIRE: &str = include_str!("../fixtures/wire-2.1.318.json");

/// The uuids the capture's stdin lines carried, in the order they were sent: a prompt
/// whose turn called a tool, a prompt whose turn was steered, the steer, a prompt whose
/// turn was interrupted, and the prompt after `--resume`.
const PROMPTS: [&str; 5] = [
    "4e715c07-a686-4be5-9a7e-570ed31c75ff",
    "c8e8348f-e329-466d-a24e-ebe566cb5aa7",
    "94ad3054-4ccb-4ed2-a939-6780d4e61c6e",
    "c4e95b1b-2f91-4297-9c1a-2e1f57813747",
    "763741f3-9efe-4c53-87df-97dbec3089ec",
];

fn wire() -> Vec<Vec<Value>> {
    serde_json::from_str(WIRE).unwrap()
}

/// A message as a request carried it, without cache markers and with string content as
/// one text block: the form the journal records it in.
fn block_form(message: &Value) -> Value {
    fn strip(value: &Value) -> Value {
        match value {
            Value::Object(members) => Value::Object(
                members
                    .iter()
                    .filter(|(key, _)| key.as_str() != "cache_control")
                    .map(|(key, value)| (key.clone(), strip(value)))
                    .collect(),
            ),
            Value::Array(items) => Value::Array(items.iter().map(strip).collect()),
            other => other.clone(),
        }
    }
    let mut message = strip(message);
    let content = message["content"].clone();
    message["content"] = Value::Array(as_blocks(&content));
    message
}

fn whole(dir: &tempfile::TempDir, text: &str) -> Journal {
    let path = dir.path().join("session.jsonl");
    std::fs::write(&path, text).unwrap();
    let mut journal = Journal::new(&path);
    journal.refresh().unwrap();
    journal
}

/// The captured session file records the system text it was launched with in its prompt
/// snapshots, which the reader takes, the newest last. A file with none yet has none, and
/// a snapshot whose system prompt isn't a list of texts is read as such.
#[test]
fn the_prompt_snapshot_gives_the_system_text_claude_code_sends() {
    let dir = tempfile::tempdir().unwrap();
    let journal = whole(&dir, SESSION);
    assert_eq!(
        journal.prompt_snapshot(),
        Some(Some(&["You are the plan runner.".to_owned()][..]))
    );
    let first = SESSION
        .lines()
        .take_while(|line| !line.contains(PROMPT_SNAPSHOT))
        .map(|line| format!("{line}\n"))
        .collect::<String>();
    assert_eq!(whole(&dir, &first).prompt_snapshot(), None);
    let odd = format!(
        "{first}{}\n",
        json!({"type": "attachment", "attachment": {"type": PROMPT_SNAPSHOT, "systemPrompt": "text"}})
    );
    assert_eq!(whole(&dir, &odd).prompt_snapshot(), Some(None));
}

#[test]
fn every_request_is_rebuilt_as_the_wire_carried_it() {
    let dir = tempfile::tempdir().unwrap();
    let journal = whole(&dir, SESSION);
    let wire = wire();
    assert_eq!(journal.request_count(), wire.len());
    for (index, sent) in wire.iter().enumerate() {
        let id = journal.index.request(index).id.to_owned();
        let rebuilt = journal.request_messages(&id).unwrap().unwrap();
        let sent: Vec<Value> = sent.iter().map(block_form).collect();
        assert_eq!(rebuilt, sent, "request {index} ({id})");
    }
}

#[test]
fn entries_are_the_newest_request_with_its_answer_once_asked() {
    let dir = tempfile::tempdir().unwrap();
    let journal = whole(&dir, SESSION);
    let last = wire().pop().unwrap();
    let entries = journal.entries(false).unwrap();
    assert_eq!(
        entries
            .iter()
            .map(|entry| entry.body_hash.clone())
            .collect::<Vec<_>>(),
        last.iter().map(message_hash).collect::<Vec<_>>()
    );
    let mut ids: Vec<_> = last.iter().map(message_hash).collect();
    for (at, id) in [
        (2, "msg_standin_0001"),
        (4, "msg_standin_0002"),
        (6, "msg_standin_0003"),
        (8, "msg_standin_0004"),
    ] {
        ids[at] = id.into();
    }
    assert_eq!(
        entries
            .iter()
            .map(|entry| entry.mid.clone())
            .collect::<Vec<_>>(),
        ids
    );
    assert_eq!(
        entries.iter().map(|e| e.role.as_str()).collect::<Vec<_>>(),
        last.iter()
            .map(|m| m["role"].as_str().unwrap())
            .collect::<Vec<_>>()
    );
    // The answer to the newest request, written as rows after it, joins once the turn
    // has ended.
    let with_reply = journal.entries(true).unwrap();
    assert_eq!(with_reply.len(), entries.len() + 1);
    assert_eq!(with_reply[..entries.len()], entries[..]);
    let answer = journal.bodies(&[&with_reply.last().unwrap().mid]).unwrap();
    assert_eq!(
        answer[&with_reply.last().unwrap().mid],
        json!({"role": "assistant", "content": [{"type": "text", "text": "Plain answer."}]})
    );
}

#[test]
fn an_unreferenced_main_thread_api_error_ends_only_the_latest_unanswered_request() {
    let dir = tempfile::tempdir().unwrap();
    let first = json!({"role": "user", "content": [{"type": "text", "text": "first"}]});
    let second = json!({"role": "user", "content": [{"type": "text", "text": "second"}]});
    let prefix = [
        blob(&first),
        request("r1", None, 0, &[&first]),
        blob(&second),
        request("r2", Some("r1"), 1, &[&second]),
    ]
    .join("\n")
        + "\n";
    // The shape emitted by Claude Code 2.1.318 for an HTTP 500: no requestRef,
    // a synthetic message id and zero placeholders rather than provider usage.
    let error = json!({"type": "assistant", "isSidechain": false, "isApiErrorMessage": true,
        "apiErrorStatus": 500, "error": "server_error", "failedResponseHadNoToolCall": true,
        "timestamp": "2026-01-01T00:00:01.000Z", "uuid": "error-row",
        "message": {"id": "synthetic-error-id", "role": "assistant", "model": "<synthetic>",
            "content": [{"type": "text", "text": "API Error: 500 stand-in api_error"}],
            "stop_reason": "stop_sequence", "usage": {"input_tokens": 0, "output_tokens": 0}}});
    let journal = whole(&dir, &format!("{prefix}{error}\n"));
    assert!(journal.latest_answered());
    assert!(journal.index.reply("r1").is_none());
    let entries = journal.entries(true).unwrap();
    assert_eq!(entries.len(), 3);
    let error_body = json!({"role": "assistant", "content": [{"type": "text", "text": "API Error: 500 stand-in api_error"}]});
    assert_eq!(
        entries
            .iter()
            .map(|entry| entry.body_hash.clone())
            .collect::<Vec<_>>(),
        [&first, &second, &error_body].map(message_hash)
    );
    let last = entries.last().unwrap();
    let response = journal.response(&last.mid).unwrap().unwrap();
    assert_eq!(
        response.facts.row_kind,
        Some(crate::bridge::shim_v4::RowKind::ApiError)
    );
    assert_eq!(response.step_facts(&last.mid).input_tokens, None);
    assert_eq!(journal.bodies(&[&last.mid]).unwrap()[&last.mid], error_body);

    let mut sidechain = error.clone();
    sidechain["isSidechain"] = json!(true);
    let mut synthetic = error.clone();
    synthetic["isApiErrorMessage"] = json!(false);
    for row in [sidechain, synthetic] {
        let journal = whole(&dir, &format!("{prefix}{row}\n"));
        assert!(!journal.latest_answered());
        assert_eq!(journal.entries(true).unwrap().len(), 2);
    }
    let journal = whole(&dir, &format!("{error}\n"));
    assert!(
        journal.entries(true).unwrap().is_empty(),
        "no request to own the error"
    );
    let boundary = json!({"type": "system", "subtype": "compact_boundary", "uuid": "boundary"});
    let journal = whole(&dir, &format!("{prefix}{boundary}\n{error}\n"));
    assert!(
        journal.index.reply("r2").is_none(),
        "no request after the boundary"
    );
}

#[test]
fn bodies_are_served_as_the_wire_sends_a_message_it_does_not_mark() {
    let dir = tempfile::tempdir().unwrap();
    let journal = whole(&dir, SESSION);
    let last = wire().pop().unwrap();
    let entries = journal.entries(false).unwrap();
    let mids: Vec<&str> = entries.iter().map(|e| e.mid.as_str()).collect();
    let bodies = journal.bodies(&mids).unwrap();
    for (at, (entry, sent)) in entries.iter().zip(&last).enumerate() {
        assert_eq!(bodies[&entry.mid], served_form(sent), "entry {at}");
        // Every message but the last went out unmarked, exactly as it is served once
        // its plan tool names are the model's.
        if at + 1 < last.len() {
            let mut sent = sent.clone();
            for block in sent["content"].as_array_mut().into_iter().flatten() {
                if block["type"] == "tool_use" {
                    block["name"] = json!("echo");
                }
            }
            assert_eq!(bodies[&entry.mid], sent, "entry {at}");
        }
    }
    // The last message carried the request's cache marker, which kept it a one-block
    // list; unmarked it goes as the string every later request sends.
    let newest = last.last().unwrap();
    assert_eq!(
        newest["content"][0]["cache_control"],
        json!({"type": "ephemeral"})
    );
    assert_eq!(
        bodies[mids[mids.len() - 1]]["content"],
        "[[script:plain]] after resume"
    );
    // Plan tools are served under the names the model sees.
    assert_eq!(bodies[mids[2]]["content"][1]["name"], "echo");
    assert_eq!(last[2]["content"][1]["name"], "mcp__thalamus__echo");
    // The first prompt went out as a string every time but its first request.
    assert_eq!(
        bodies[mids[0]]["content"],
        "[[script:tt-echo]] call echo please"
    );
    // Claude Code's own role `system` message keeps the member it sends with it.
    assert_eq!(
        bodies[mids[1]],
        json!({"role": "system", "content": [], "output_config": {"effort": "medium"}})
    );
}

#[test]
fn a_reader_following_the_file_as_it_grows_gives_the_same_ids() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("growing.jsonl");
    let mut growing = Journal::new(&path);
    let mut out = std::fs::File::create(&path).unwrap();
    let bytes = SESSION.as_bytes();
    // Written in odd-sized pieces, so most refreshes meet a line cut in two.
    let mut written = 0;
    let mut seen_requests = 0;
    for size in [1usize, 7, 300, 4096, 13].iter().cycle() {
        if written == bytes.len() {
            break;
        }
        let end = (written + size).min(bytes.len());
        out.write_all(&bytes[written..end]).unwrap();
        out.flush().unwrap();
        written = end;
        growing.refresh().unwrap();
        if growing.request_count() != seen_requests {
            seen_requests = growing.request_count();
            // A reader of the same file read whole, from the start, at this point.
            let complete = bytes[..written]
                .iter()
                .rposition(|b| *b == b'\n')
                .map_or(0, |at| at + 1);
            let fresh = whole(
                &tempfile::tempdir().unwrap(),
                std::str::from_utf8(&bytes[..complete]).unwrap(),
            );
            assert_eq!(growing.entries(true).unwrap(), fresh.entries(true).unwrap());
        }
    }
    let fresh = whole(&tempfile::tempdir().unwrap(), SESSION);
    assert_eq!(
        growing.entries(false).unwrap(),
        fresh.entries(false).unwrap()
    );
    assert_eq!(growing.entries(true).unwrap(), fresh.entries(true).unwrap());
    assert_eq!(seen_requests, 6);
}

/// Lines one reader's refresh took in are still news to the host's pass over the journal
/// ([`Journal::take_grown`]): a read for the gateway or the session's compaction that
/// refreshes first doesn't hide a new prompt from the pass that hands it to the runner.
/// A line cut in two is no news until its end is written, and news is told once.
#[test]
fn lines_another_reader_took_in_are_news_to_the_next_pass() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("read-by-others.jsonl");
    let mut journal = Journal::new(&path);
    assert!(!journal.take_grown(), "no file yet");
    let mut out = std::fs::File::create(&path).unwrap();
    let (first, rest) = SESSION.split_at(SESSION.find('\n').unwrap() + 1);
    out.write_all(first.as_bytes()).unwrap();
    out.write_all(&rest.as_bytes()[..5]).unwrap();
    out.flush().unwrap();
    // Another reader refreshes first; the pass's own refresh then reads nothing new.
    assert!(journal.refresh().unwrap());
    assert!(!journal.refresh().unwrap());
    assert!(
        journal.take_grown(),
        "the pass missed the line another reader read"
    );
    assert!(!journal.take_grown(), "the same lines were news twice");
    // More of the cut line, still without its end: no news.
    out.write_all(&rest.as_bytes()[5..6]).unwrap();
    out.flush().unwrap();
    assert!(!journal.refresh().unwrap());
    assert!(!journal.take_grown(), "half a line was news");
    // The rest of the cut line, read by another reader first again.
    let end = rest.find('\n').unwrap() + 1;
    out.write_all(&rest.as_bytes()[6..end]).unwrap();
    out.flush().unwrap();
    assert!(journal.refresh().unwrap());
    assert!(journal.take_grown());
}

#[test]
fn a_prompt_lands_in_the_first_request_that_carried_it() {
    let dir = tempfile::tempdir().unwrap();
    let journal = whole(&dir, SESSION);
    let wire = wire();
    let landing = |at: usize, text: &str| journal.landing(PROMPTS[at], text, &[]).unwrap();
    assert_eq!(
        landing(0, "[[script:tt-echo]] call echo please"),
        Some(message_hash(&wire[0][0]))
    );
    assert_eq!(
        landing(1, "[[script:tt-slow]] start slow"),
        Some(message_hash(&wire[2][5]))
    );
    // This capture's mod dropped Claude Code's notice of the steer, so no request
    // carried it: a steer that never reached the model never lands.
    assert_eq!(landing(2, "steer: also mention the weather"), None);
    // The interrupted prompt landed as the request before the interrupt carried it; the
    // request after `--resume` merged it with the interruption's record.
    assert_eq!(
        landing(3, "[[script:tt-int]] start long"),
        Some(message_hash(&wire[4][9]))
    );
    assert_eq!(
        landing(4, "[[script:plain]] after resume"),
        Some(message_hash(&wire[5][11]))
    );
    assert_eq!(journal.landing("not-a-delivery", "x", &[]).unwrap(), None);
}

/// A prompt of files alone, with no text, lands on the first new message of the first
/// request after its row that holds a block of each of its files' types: here the user
/// message Claude Code makes of the prompt's row and the note it adds after an image. A
/// message holding fewer blocks of a type, or none, is not it, and a prompt with neither
/// text nor files is never found.
#[test]
fn a_prompt_of_files_alone_lands_in_the_first_message_carrying_them() {
    let image = json!({"type": "image", "source": {"type": "base64",
        "media_type": "image/png", "data": "iVBORw0KGgo="}});
    let note = json!({"type": "text", "text": "[Image: source: /tmp/images/1.png]"});
    let first = json!({"role": "user", "content": "first"});
    let answer = json!({"role": "assistant", "content": [{"type": "text", "text": "Done."}]});
    let photo = json!({"role": "user", "content": [image, note]});
    let row = |uuid: &str, content: Value, meta: bool| {
        let mut row = json!({"type": "user", "uuid": uuid,
            "message": {"role": "user", "content": content}});
        if meta {
            row["isMeta"] = json!(true);
        }
        row.to_string()
    };
    let text = [
        row("p0", json!("first"), false),
        blob(&first),
        request("r0", None, 0, &[&first]),
        blob(&answer),
        row("m1", json!([image]), false),
        row("m1-note", json!([note]), true),
        blob(&photo),
        request("r1", Some("r0"), 1, &[&answer, &photo]),
    ]
    .join("\n")
        + "\n";
    let dir = tempfile::tempdir().unwrap();
    let journal = whole(&dir, &text);
    assert_eq!(
        journal.landing("m1", "", &["image"]).unwrap(),
        Some(message_hash(&photo))
    );
    assert_eq!(
        journal.landing("m1", "", &["image", "image"]).unwrap(),
        None
    );
    assert_eq!(journal.landing("m1", "", &["document"]).unwrap(), None);
    assert_eq!(journal.landing("m1", "", &[]).unwrap(), None);
    // A prompt with text is still found by its text.
    assert_eq!(
        journal.landing("p0", "first", &[]).unwrap(),
        Some(message_hash(&first))
    );
}

/// On a session recorded with host-text rules from version 1 on, every read serves the
/// photo's message without the note Claude Code added naming its saved copy, while the
/// entry keeps the id Claude Code's hash gives it and the prompt still lands there. A
/// session recorded with none serves the note as Claude Code wrote it.
#[test]
fn a_session_recorded_with_host_text_rules_reads_without_image_notes() {
    let dir = tempfile::tempdir().unwrap();
    let folder = dir.path().join("sessions").join("s");
    let file = super::super::process::session_file(
        &folder,
        std::path::Path::new("/work/project"),
        uuid::Uuid::nil(),
    );
    std::fs::create_dir_all(file.parent().unwrap()).unwrap();
    let image = json!({"type": "image", "source": {"type": "base64",
        "media_type": "image/png", "data": "iVBORw0KGgo="}});
    let note = json!({"type": "text", "text": format!("[Image: source: {}/tmp/claude-999/-work-project/s/images/1.png]", folder.display())});
    let said = json!({"type": "text", "text": "What is in this photo?"});
    let first = json!({"role": "user", "content": "first"});
    let answer = json!({"role": "assistant", "content": [{"type": "text", "text": "Done."}]});
    let photo = json!({"role": "user", "content": [said, image, note]});
    let row = |uuid: &str, content: Value, meta: bool| {
        let mut row = json!({"type": "user", "uuid": uuid,
            "message": {"role": "user", "content": content}});
        if meta {
            row["isMeta"] = json!(true);
        }
        row.to_string()
    };
    let text = [
        row("p0", json!("first"), false),
        blob(&first),
        request("r0", None, 0, &[&first]),
        blob(&answer),
        row("m1", json!([said, image]), false),
        row("m1-note", json!([note]), true),
        blob(&photo),
        request("r1", Some("r0"), 1, &[&answer, &photo]),
    ]
    .join("\n")
        + "\n";
    std::fs::write(&file, text).unwrap();
    let read = |rules: u32| {
        let mut journal = Journal::for_session(&file, rules);
        journal.refresh().unwrap();
        let mids: Vec<String> = journal
            .entries(false)
            .unwrap()
            .into_iter()
            .map(|entry| entry.mid)
            .collect();
        let landed = journal
            .landing("m1", "What is in this photo?", &["image"])
            .unwrap();
        let bodies = journal
            .bodies(&mids.iter().map(String::as_str).collect::<Vec<_>>())
            .unwrap();
        (mids, landed, bodies)
    };
    let (mids, landed, bodies) = read(1);
    assert_eq!(mids[2], message_hash(&photo));
    assert_eq!(landed.as_deref(), Some(mids[2].as_str()));
    assert_eq!(
        bodies[&mids[2]],
        json!({"role": "user", "content": [said, image]})
    );
    let (old_mids, old_landed, old_bodies) = read(0);
    assert_eq!((old_mids.clone(), old_landed), (mids.clone(), landed));
    assert_eq!(old_bodies[&mids[2]], photo);
    assert_eq!(
        Journal::new(&file).image_notes,
        None,
        "a reader with no rules takes nothing out"
    );
    for mid in &mids[..2] {
        assert_eq!(bodies[mid], old_bodies[mid]);
    }
}

/// On a session recorded with host-text rules from version 2 on, the turn after a run
/// its output cap held reads without Claude Code's continuation and the interrupt marker
/// its held request left, merged in front of the person's prompt: the entry keeps the id
/// Claude Code's hash gives it, the prompt still lands there, and the marker it no longer
/// serves isn't marked as host text. A session recorded with version 1 serves the message
/// as Claude Code wrote it, its marker marked.
#[test]
fn a_session_recorded_with_rules_2_reads_without_held_continuations() {
    use super::held_continuation::CONTINUATION;
    use super::host_parts::{HostBlock, INTERRUPTED_MARKER};
    let dir = tempfile::tempdir().unwrap();
    let file = super::super::process::session_file(
        &dir.path().join("sessions").join("s"),
        std::path::Path::new("/work/project"),
        uuid::Uuid::nil(),
    );
    std::fs::create_dir_all(file.parent().unwrap()).unwrap();
    let text = |text: &str| json!({"type": "text", "text": text});
    let first = json!({"role": "user", "content": "bounded response"});
    let cut = json!({"role": "assistant", "content": [text("one two three")]});
    let next = json!({"role": "user", "content": [text(&format!("{CONTINUATION}\n")),
        text(&format!("{INTERRUPTED_MARKER}\n")), text("and next?")]});
    let row = |uuid: &str, content: Value| {
        json!({"type": "user", "uuid": uuid, "message": {"role": "user", "content": content}})
            .to_string()
    };
    let lines = [
        row("p0", json!("bounded response")),
        blob(&first),
        request("r0", None, 0, &[&first]),
        blob(&cut),
        row("c1", json!([text(CONTINUATION)])),
        row("i1", json!([text(INTERRUPTED_MARKER)])),
        row("p1", json!("and next?")),
        blob(&next),
        request("r1", Some("r0"), 1, &[&cut, &next]),
    ]
    .join("\n")
        + "\n";
    std::fs::write(&file, lines).unwrap();
    let read = |rules: u32| {
        let mut journal = Journal::for_session(&file, rules);
        journal.refresh().unwrap();
        let mids: Vec<String> = journal
            .entries(false)
            .unwrap()
            .into_iter()
            .map(|entry| entry.mid)
            .collect();
        let landed = journal.landing("p1", "and next?", &[]).unwrap();
        let bodies = journal
            .bodies(&mids.iter().map(String::as_str).collect::<Vec<_>>())
            .unwrap();
        let marked = journal.host_blocks(&mids[2]).unwrap();
        (mids, landed, bodies, marked)
    };
    let (mids, landed, bodies, marked) = read(2);
    assert_eq!(mids[2], message_hash(&next));
    assert_eq!(landed.as_deref(), Some(mids[2].as_str()));
    // Served as Claude Code serves a message of one text block: as its text.
    assert_eq!(
        bodies[&mids[2]],
        json!({"role": "user", "content": "and next?"})
    );
    assert_eq!(marked, []);
    let (old_mids, old_landed, old_bodies, old_marked) = read(1);
    assert_eq!((old_mids.clone(), old_landed), (mids.clone(), landed));
    assert_eq!(old_bodies[&mids[2]], next);
    assert_eq!(
        old_marked,
        [HostBlock {
            index: 1,
            code: Some(cortexkit_role_llm_runner::display::host_codes::INTERRUPTED)
        }]
    );
    for mid in &mids[..2] {
        assert_eq!(bodies[mid], old_bodies[mid]);
    }
}

/// A journal line for a blob holding `message`.
fn blob(message: &Value) -> String {
    json!({"type": "api-request-blob", "hash": message_hash(message), "message": message})
        .to_string()
}

fn request(id: &str, base: Option<&str>, keep: usize, tail: &[&Value]) -> String {
    json!({"type": "api-request", "id": id, "base": base, "keep": keep,
        "tail": tail.iter().map(|m| message_hash(m)).collect::<Vec<_>>()})
    .to_string()
}

#[test]
fn a_moved_answer_keeps_its_request_identity_and_times_when_the_next_request_appends_it() {
    let ask = json!({"role":"user","content":[{"type":"text","text":"again"}]});
    let same = json!({"role":"assistant","content":[{"type":"text","text":"same"}]});
    let mut moved: Value = serde_json::from_str(&request("move", None, 0, &[&ask, &same])).unwrap();
    moved["sessionId"] = json!(uuid::Uuid::from_u128(1));
    moved["querySource"] = json!(MOVE_IN_REQUEST_SOURCE);
    moved["movedAfterBorder"] = json!(true);
    moved["journalScopedIds"] = json!(true);
    let mut rows = vec![blob(&ask), blob(&same), moved.to_string()];
    let dir = tempfile::tempdir().unwrap();
    for (n, keep) in [(1, 2), (2, 3), (3, 5)] {
        let id = format!("r{n}");
        let base = if n == 1 {
            "move".to_owned()
        } else {
            format!("r{}", n - 1)
        };
        let mut req: Value = serde_json::from_str(&request(
            &id,
            Some(&base),
            keep,
            &if n == 1 {
                vec![&ask]
            } else {
                vec![&same, &ask]
            },
        ))
        .unwrap();
        req["timestamp"] = json!(format!("2026-01-01T00:00:0{n}.000Z"));
        rows.push(req.to_string());
        rows.push(
            json!({"type":"assistant", "requestRef":id,
            "timestamp":format!("2026-01-01T00:00:0{n}.125Z"),
            "message":{"id":format!("msg_{n}"),"role":"assistant","model":"model",
                "stop_reason":"end_turn","content":same["content"]}})
            .to_string(),
        );
        let journal = whole(&dir, &(rows.join("\n") + "\n"));
        let entries = journal.entries(true).unwrap();
        assert!(entries[1].mid.starts_with(&message_hash(&same)));
        for i in 1..=n {
            let mid = &entries[1 + 2 * i].mid;
            assert_eq!(mid, &format!("msg_{i}"), "request {n}");
            let timing = journal.entry_facts(mid).unwrap().step_timing.unwrap();
            assert_eq!(timing.finished_at_ms - timing.started_at_ms, 125);
        }
    }
}

/// A chat with ten equal answers from another harness, in which Claude Code gives ten more.
/// Every third request comes from a new process and names all messages again. Answers the
/// lines, and the ids that the messages have at the end.
fn equal_answers_on_both_sides_of_a_move(scoped: bool) -> (Vec<String>, Vec<String>) {
    let ask =
        |n: usize| json!({"role":"user","content":[{"type":"text","text":format!("turn {n}")}]});
    let same = json!({"role":"assistant","content":[{"type":"text","text":"sent"}]});
    let mut messages = Vec::new();
    let mut lines = vec![blob(&same)];
    for n in 0..10 {
        lines.push(blob(&ask(n)));
        messages.extend([ask(n), same.clone()]);
    }
    let all =
        |messages: &[Value], id: &str| request(id, None, 0, &messages.iter().collect::<Vec<_>>());
    let mut moved: Value = serde_json::from_str(&all(&messages, "move")).unwrap();
    moved["sessionId"] = json!(uuid::Uuid::from_u128(1));
    moved["querySource"] = json!(MOVE_IN_REQUEST_SOURCE);
    moved["movedAfterBorder"] = json!(true);
    if scoped {
        moved["journalScopedIds"] = json!(true);
    }
    lines.push(moved.to_string());
    let mut last = "move".to_owned();
    for n in 10..20 {
        lines.push(blob(&ask(n)));
        let (id, kept) = (format!("r{n}"), messages.len() - 1);
        messages.push(ask(n));
        lines.push(if n % 3 == 0 {
            all(&messages, &id)
        } else if n == 10 {
            request(&id, Some(&last), kept + 1, &[&ask(n)])
        } else {
            request(&id, Some(&last), kept, &[&same, &ask(n)])
        });
        lines.push(
            json!({"type":"assistant", "requestRef":id, "message":{"id":format!("msg_{n}"),
                "role":"assistant","model":"model","stop_reason":"end_turn","content":same["content"]}})
            .to_string(),
        );
        messages.push(same.clone());
        last = id;
    }
    let suffix = if scoped {
        crate::runner::harness_move::transcript::journal_suffix(uuid::Uuid::from_u128(1))
    } else {
        String::new()
    };
    let hash = message_hash(&same);
    let names = messages
        .iter()
        .enumerate()
        .map(|(at, message)| match at % 2 {
            0 => format!("{}{suffix}", message_hash(message)),
            _ if at > 20 => format!("msg_{}", at / 2),
            _ if at == 1 => format!("{hash}{suffix}"),
            _ => format!("{hash}.{}{suffix}", at / 2),
        });
    (lines, names.collect())
}

#[test]
fn equal_answers_before_and_after_a_move_keep_their_ids_in_every_process() {
    for scoped in [true, false] {
        let (lines, names) = equal_answers_on_both_sides_of_a_move(scoped);
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("session.jsonl");
        std::fs::write(&path, "").unwrap();
        let mut live = Journal::new(&path);
        for end in 1..=lines.len() {
            let text = lines[..end].join("\n") + "\n";
            std::fs::write(&path, &text).unwrap();
            live.refresh().unwrap();
            let mids = |journal: &Journal| -> Vec<String> {
                let entries = journal.entries(true).unwrap();
                entries.into_iter().map(|entry| entry.mid).collect()
            };
            let now = mids(&live);
            assert_eq!(now, names[..now.len()], "scoped {scoped}, line {end}");
            assert_eq!(
                mids(&whole(&dir, &text)),
                now,
                "scoped {scoped}, line {end}"
            );
        }
        assert_eq!(live.entries(true).unwrap().len(), names.len());
    }
}

/// Versions up to 0.1.4 stored such messages under other ids. The runner's store and the
/// compaction provider know them by these, so they stay, and only new answers get their own.
#[test]
fn messages_keep_the_ids_that_an_older_version_stored() {
    let (lines, names) = equal_answers_on_both_sides_of_a_move(false);
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("session.jsonl");
    // Up to the answer of the 15th turn, with the newest ids on the oldest answers.
    let end = 1 + 10 + 1 + 5 * 3;
    std::fs::write(&path, lines[..end].join("\n") + "\n").unwrap();
    let hash = names[1].clone();
    let mut stored = names[..30].to_vec();
    for own in 10..14 {
        stored[2 * (own - 10) + 1] = format!("msg_{own}");
        stored[2 * own + 1] = format!("{hash}.{own}");
    }
    let known = stored.clone();
    let mut journal = Journal::new(&path).named_as_stored(std::sync::Arc::new(move |asked| {
        let place = |name: &String| known.iter().position(|mid| mid == name);
        asked
            .iter()
            .filter_map(|name| Some((name.clone(), place(name)? as u64 + 7)))
            .collect()
    }));
    journal.refresh().unwrap();
    let mids = |journal: &Journal| -> Vec<String> {
        let entries = journal.entries(true).unwrap();
        entries.into_iter().map(|entry| entry.mid).collect()
    };
    assert_eq!(mids(&journal), stored);
    for (at, mid) in stored.iter().enumerate() {
        assert_eq!(
            journal.history(true).unwrap().position_of_mid(mid),
            Some(at)
        );
    }
    for end in end..=lines.len() {
        std::fs::write(&path, lines[..end].join("\n") + "\n").unwrap();
        journal.refresh().unwrap();
        let now = mids(&journal);
        assert_eq!(now[..30], stored, "line {end}");
        assert_eq!(now[30..], names[30..now.len()], "line {end}");
    }
}

#[test]
fn identical_messages_on_two_visits_do_not_share_an_id() {
    let message = json!({"role":"user","content":[{"type":"text","text":"ok"}]});
    let hash = message_hash(&message);
    let read = |visit: u128, scoped: bool| {
        let dir = tempfile::tempdir().unwrap();
        let mut first: Value = serde_json::from_str(&request("r1", None, 0, &[&message])).unwrap();
        first["sessionId"] = json!(uuid::Uuid::from_u128(visit));
        first["querySource"] = json!(MOVE_IN_REQUEST_SOURCE);
        first["movedAfterBorder"] = json!(true);
        if scoped {
            first["journalScopedIds"] = json!(true);
        }
        let text = [
            blob(&message),
            first.to_string(),
            request("r2", Some("r1"), 1, &[&message]),
        ]
        .join("\n")
            + "\n";
        let mut journal = whole(&dir, &text);
        let entries = journal.entries(false).unwrap();
        assert_eq!(entries.len(), 2);
        let names = [&entries[0].mid, &entries[1].mid];
        assert_ne!(names[0], names[1]);
        let known = journal.known(false, &[hash.clone(), hash.clone()]).unwrap();
        let sent = json!({"messages": [message, message]});
        let prompt = crate::claude_code::gateway::turn_prompt(&sent).unwrap();
        assert_eq!(journal.request_user_mid(&prompt), *names[1]);
        assert_eq!(
            journal.request_note_anchor(names[1]).as_ref(),
            Some(&prompt)
        );
        assert_eq!(journal.request_user_mid(&hash), *names[0]);
        for (i, name) in names.into_iter().enumerate() {
            assert_eq!(known[i].as_ref().unwrap().mid, *name);
            assert_eq!(
                journal.history(false).unwrap().position_of_mid(name),
                Some(i)
            );
            assert_eq!(journal.bodies(&[name]).unwrap()[name]["content"], "ok");
        }
        let mut reopened = Journal::new(dir.path().join("session.jsonl"));
        reopened.refresh().unwrap();
        assert_eq!(reopened.entries(false).unwrap(), entries);
        entries.into_iter().map(|item| item.mid).collect::<Vec<_>>()
    };
    let first = read(1, true);
    let second = read(2, true);
    let legacy = read(3, false);
    assert_eq!(legacy, [hash.clone(), format!("{hash}.1")]);
    assert!(first
        .iter()
        .all(|id| !second.contains(id) && !legacy.contains(id)));
}

#[test]
fn a_repeated_message_takes_its_place_in_the_id() {
    let ok = json!({"role": "user", "content": [{"type": "text", "text": "ok"}]});
    let done = json!({"role": "assistant", "content": [{"type": "text", "text": "Done."}]});
    let text = [
        blob(&ok),
        blob(&done),
        request("r1", None, 0, &[&ok, &done, &ok]),
        request("r2", Some("r1"), 3, &[&done, &ok]),
    ]
    .join("\n")
        + "\n";
    let dir = tempfile::tempdir().unwrap();
    let journal = whole(&dir, &text);
    let (ok, done) = (message_hash(&ok), message_hash(&done));
    assert_eq!(
        journal
            .entries(false)
            .unwrap()
            .into_iter()
            .map(|e| e.mid)
            .collect::<Vec<_>>(),
        vec![
            ok.clone(),
            done.clone(),
            format!("{ok}.1"),
            format!("{done}.1"),
            format!("{ok}.2")
        ]
    );
    // Every repeat reads back the same body.
    let bodies = journal
        .bodies(&[&ok, &format!("{ok}.2"), &format!("{done}.1")])
        .unwrap();
    assert_eq!(bodies[&ok]["content"], "ok");
    assert_eq!(bodies[&format!("{ok}.2")]["content"], "ok");
    assert_eq!(bodies[&format!("{done}.1")]["role"], "assistant");
}

#[test]
fn a_request_naming_what_the_file_lacks_is_refused() {
    let ok = json!({"role": "user", "content": "ok"});
    let dir = tempfile::tempdir().unwrap();
    // A tail hash with no blob or row behind it.
    let journal = whole(&dir, &(request("r1", None, 0, &[&ok]) + "\n"));
    assert!(matches!(
        journal.entries(false),
        Err(JournalError::Unresolved(_))
    ));
    // A base the file doesn't hold.
    let text = [blob(&ok), request("r2", Some("gone"), 1, &[&ok])].join("\n") + "\n";
    let journal = whole(&tempfile::tempdir().unwrap(), &text);
    assert!(matches!(
        journal.entries(false),
        Err(JournalError::Unresolved(_))
    ));
}

#[test]
fn a_body_changed_in_place_is_refused_not_served() {
    let dir = tempfile::tempdir().unwrap();
    let journal = whole(&dir, SESSION);
    let first = journal.entries(false).unwrap()[0].mid.clone();
    // Same length, other text: the reader's byte ranges still fit, the hash doesn't.
    let changed = SESSION.replace("call echo please", "call echo PLEASE");
    std::fs::write(journal.path(), changed).unwrap();
    assert!(matches!(
        journal.bodies(&[&first]),
        Err(JournalError::Changed(_))
    ));
}

#[test]
fn an_answer_whose_request_was_never_journalled_is_reported() {
    let answer = json!({"type": "assistant", "uuid": "a1", "requestRef": "r-missing",
        "message": {"id": "msg_1", "role": "assistant", "content": [{"type": "text", "text": "hi"}]}});
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("session.jsonl");
    std::fs::write(&path, format!("{answer}\n")).unwrap();
    let mut journal = Journal::new(&path);
    journal.refresh().unwrap();
    assert_eq!(journal.unjournalled(Duration::ZERO), vec!["r-missing"]);
    assert!(journal.unjournalled(Duration::from_secs(3600)).is_empty());
    let mut out = std::fs::OpenOptions::new()
        .append(true)
        .open(&path)
        .unwrap();
    writeln!(out, "{}", request("r-missing", None, 0, &[])).unwrap();
    journal.refresh().unwrap();
    assert!(journal.unjournalled(Duration::ZERO).is_empty());
}

#[test]
fn canonical_json_sorts_keys_keeps_text_and_drops_cache_markers() {
    let value = json!({"b": 1, "a": {"cache_control": {"type": "ephemeral"}, "z": "é ✓", "y": [true, null]}});
    assert_eq!(
        canonical(&value, true),
        r#"{"a":{"y":[true,null],"z":"é ✓"},"b":1}"#
    );
    assert_eq!(
        canonical(&value, false),
        r#"{"a":{"cache_control":{"type":"ephemeral"},"y":[true,null],"z":"é ✓"},"b":1}"#
    );
    // String content and one text block are the same message to Claude Code.
    assert_eq!(
        message_hash(&json!({"role": "user", "content": "hi"})),
        message_hash(&json!({"role": "user", "content": [{"type": "text", "text": "hi"}]}))
    );
}

/// An answer's response as Claude Code recorded it on the answer's rows: the model, and
/// the usage on the last row, which carries the counts the response ended with. A prompt
/// and an id the file doesn't hold have none.
#[test]
fn an_answer_names_the_model_and_usage_its_response_ended_with() {
    let prompt = json!({"role": "user", "content": [{"type": "text", "text": "hi"}]});
    let row = |block: Value, output: u64| {
        json!({"type": "assistant", "uuid": format!("a{output}"), "requestRef": "r1",
            "message": {"id": "msg_1", "type": "message", "role": "assistant",
                "model": "claude-haiku-5-5", "content": [block],
                "usage": {"input_tokens": 12, "cache_read_input_tokens": 300,
                    "cache_creation_input_tokens": 40, "output_tokens": output}}})
        .to_string()
    };
    let text = [
        blob(&prompt),
        request("r1", None, 0, &[&prompt]),
        row(json!({"type": "text", "text": "Calling."}), 1),
        row(
            json!({"type": "tool_use", "id": "t1", "name": "echo", "input": {}}),
            9,
        ),
    ]
    .join("\n")
        + "\n";
    let dir = tempfile::tempdir().unwrap();
    let journal = whole(&dir, &text);
    let entries = journal.entries(true).unwrap();
    assert_eq!(entries.len(), 2, "the prompt and the two-row answer");
    let response = journal.response(&entries[1].mid).unwrap().unwrap();
    assert_eq!(response.model, "claude-haiku-5-5");
    assert_eq!(response.usage["output_tokens"], 9, "the last row's count");
    assert_eq!(response.usage["input_tokens"], 12);
    assert_eq!(response.usage["cache_read_input_tokens"], 300);
    assert_eq!(response.usage["cache_creation_input_tokens"], 40);
    assert_eq!(journal.response(&entries[0].mid).unwrap(), None, "a prompt");
    assert_eq!(
        journal.response(&"0".repeat(64)).unwrap(),
        None,
        "an id the file lacks"
    );
}

/// Claude Code writes who made each call into the answer's row and leaves it out when it sends
/// the answer back. The answer reads the same before and after that request.
#[test]
fn an_answer_with_calls_reads_the_same_once_it_is_sent_back() {
    let user = json!({"role":"user","content":[{"type":"text","text":"look"}]});
    let call = json!({"type":"tool_use","id":"toolu_1","name":"echo","input":{"text":"hi"}});
    let mut written = call.clone();
    written["caller"] = json!({"type":"direct"});
    let sent = json!({"role":"assistant","content":[call]});
    let result = json!({"role":"user","content":[
        {"type":"tool_result","tool_use_id":"toolu_1","content":"hi"}]});
    let first = [
        json!({"type":"user","message":user}).to_string(),
        request("r1", None, 0, &[&user]),
        json!({"type":"assistant","requestRef":"r1","message":{"id":"msg_one","role":"assistant",
            "model":"model","content":[written]}})
        .to_string(),
    ];
    let next = [
        json!({"type":"user","message":result}).to_string(),
        blob(&sent),
        request("r2", Some("r1"), 1, &[&sent, &result]),
    ];
    let text = |lines: &[String]| lines.join("\n") + "\n";
    let dir = tempfile::tempdir().unwrap();
    let journal = whole(&dir, &text(&first));
    assert_eq!(journal.entries(true).unwrap()[1].mid, "msg_one");
    assert_eq!(journal.bodies(&["msg_one"]).unwrap()["msg_one"], sent);
    let journal = whole(&dir, &text(&[&first[..], &next[..]].concat()));
    assert_eq!(journal.entries(true).unwrap()[1].mid, "msg_one");
    assert_eq!(journal.bodies(&["msg_one"]).unwrap()["msg_one"], sent);
}

/// A call that code made, not the model, says so in what is served.
#[test]
fn a_call_from_code_keeps_its_caller() {
    let message = json!({"role":"assistant","content":[{"type":"tool_use","id":"toolu_1",
        "name":"echo","input":{},"caller":{"type":"code_execution_20250825","tool_id":"srv_1"}}]});
    assert_eq!(served_form(&message), message);
}

#[test]
fn assistant_identities_do_not_collapse_identical_bodies() {
    let user = json!({"role":"user","content":"one"});
    let answer = json!({"role":"assistant","content":[{"type":"text","text":"same"}]});
    let hash = message_hash(&answer);
    let rows = [
        json!({"type":"user","message":user}),
        json!({"type":"api-request","id":"r1","tail":[message_hash(&user)]}),
        json!({"type":"assistant","message":{"id":"msg_one","role":"assistant","model":"model","content":answer["content"]}}),
        json!({"type":"api-request","id":"r2","tail":[message_hash(&user),hash]}),
        json!({"type":"assistant","message":{"id":"msg_two","role":"assistant","model":"model","content":answer["content"]},"requestRef":"r2"}),
    ];
    let dir = tempfile::tempdir().unwrap();
    let text = rows
        .iter()
        .map(Value::to_string)
        .collect::<Vec<_>>()
        .join("\n")
        + "\n";
    let journal = whole(&dir, &text);
    let ids: Vec<_> = journal
        .entries(true)
        .unwrap()
        .into_iter()
        .map(|entry| entry.mid)
        .collect();
    assert_eq!(&ids[1..], ["msg_one", "msg_two"]);
    assert_eq!(journal.entries(false).unwrap()[1].mid, "msg_one");
    assert_eq!(journal.bodies(&["msg_one", "msg_two"]).unwrap().len(), 2);
}

/// The runner keeps the id that an answer had when it was stored. Moving the chat to another
/// harness reads the rows by these ids, also where the same words came again and the file
/// names the answer differently.
#[test]
fn a_row_is_answered_by_every_id_its_answer_ever_had() {
    let ask = |text: &str| json!({"role": "user", "content": [{"type": "text", "text": text}]});
    let same = json!({"role": "assistant", "content": [{"type": "text", "text": "same"}]});
    let other = json!({"role": "assistant", "content": [{"type": "text", "text": "other"}]});
    let reply = |request: &str, id: &str, answer: &Value| {
        json!({"type": "assistant", "requestRef": request, "message": {"id": id,
            "role": "assistant", "model": id, "content": answer["content"]}})
        .to_string()
    };
    // The first question and answer came with the chat from another harness, so no
    // row says whose the answer is.
    let asks: Vec<Value> = (0..5).map(|at| ask(&format!("question {at}"))).collect();
    let mut lines = vec![
        blob(&asks[0]),
        blob(&same),
        blob(&asks[1]),
        request("r1", None, 0, &[&asks[0], &same, &asks[1]]),
        reply("r1", "msg_one", &same),
    ];
    for (at, answer, carried) in [(2, &other, &same), (3, &same, &other), (4, &same, &same)] {
        lines.push(blob(&asks[at]));
        lines.push(request(
            &format!("r{at}"),
            Some(&format!("r{}", at - 1)),
            2 * at - 1,
            &[carried, &asks[at]],
        ));
        lines.push(reply(&format!("r{at}"), &format!("msg_{at}"), answer));
    }
    let dir = tempfile::tempdir().unwrap();
    let mut known = std::collections::BTreeMap::new();
    for end in 1..=lines.len() {
        let journal = whole(&dir, &(lines[..end].join("\n") + "\n"));
        for entry in journal.entries(true).unwrap_or_default() {
            known.insert(entry.mid, entry.body_hash);
        }
    }
    let journal = whole(&dir, &(lines.join("\n") + "\n"));
    let now: Vec<_> = journal
        .entries(true)
        .unwrap()
        .into_iter()
        .map(|entry| entry.mid)
        .collect();
    assert!(
        known.keys().all(|mid| now.contains(mid)),
        "an answer was renamed: {known:?} {now:?}"
    );
    // Versions up to 0.1.4 could name an answer by its body and how many of the same came
    // before, and later by its own id.
    let same = message_hash(&same);
    for before in 0..4 {
        known.insert(repeat_id(&unhex(&same).unwrap(), before), same.clone());
    }
    let mids: Vec<&str> = known.keys().map(String::as_str).collect();
    let rows = journal.transcript_rows(true, &mids).unwrap();
    for (mid, body) in &known {
        let row = rows.get(mid).unwrap_or_else(|| panic!("{mid} has no row"));
        assert_eq!(row["id"], json!(mid));
        assert_eq!(&message_hash(&row["message"]), body, "{mid}");
    }
    let unknown = [format!("{}.1", "0".repeat(64)), "msg_unknown".to_owned()];
    let unknown: Vec<&str> = unknown.iter().map(String::as_str).collect();
    assert!(journal.transcript_rows(true, &unknown).unwrap().is_empty());
}

#[test]
fn a_reply_keeps_its_identity_when_an_older_equal_body_is_omitted() {
    let user = json!({"role":"user","content":"one"});
    let answer = json!({"role":"assistant","content":[{"type":"text","text":"same"}]});
    let rows = [
        json!({"type":"user","message":user}),
        json!({"type":"api-request","id":"r1","tail":[message_hash(&user)]}),
        json!({"type":"assistant","requestRef":"r1","message":{"id":"msg_one","role":"assistant","model":"first","content":answer["content"]}}),
        json!({"type":"api-request","id":"r2","tail":[message_hash(&user)]}),
        json!({"type":"assistant","requestRef":"r2","message":{"id":"msg_two","role":"assistant","model":"second","content":answer["content"]}}),
    ];
    let dir = tempfile::tempdir().unwrap();
    let text = rows
        .iter()
        .map(Value::to_string)
        .collect::<Vec<_>>()
        .join("\n")
        + "\n";
    let journal = whole(&dir, &text);
    let entries = journal.entries(true).unwrap();
    assert_eq!(entries.len(), 2);
    assert_eq!(entries[1].mid, "msg_two");
    assert_eq!(
        journal.display_facts(&entries[1].mid).unwrap().model,
        "second"
    );
}

#[test]
fn ambiguous_text_only_rewrites_keep_the_hash_instead_of_guessing() {
    for thinking in [true, false] {
        let stripped = json!({"role":"assistant","content":[{"type":"text","text":"same"}]});
        let mut rows = [
            json!({"type":"api-request","id":"r1"}),
            json!({"type":"assistant","message":{"id":"msg_one","role":"assistant","model":"model","content":[{"type":"thinking","thinking":"one"},{"type":"text","text":"same"}]}}),
            json!({"type":"api-request","id":"r2"}),
            json!({"type":"assistant","message":{"id":"msg_two","role":"assistant","model":"model","content":[{"type":"redacted_thinking","data":"two"},{"type":"text","text":"same"}]}}),
            json!({"type":"api-request-blob","hash":message_hash(&stripped),"message":stripped}),
            json!({"type":"api-request","id":"r3","tail":[message_hash(&stripped)]}),
        ];
        if !thinking {
            for row in &mut rows {
                if row["type"] == "assistant" {
                    row["message"]["content"] = stripped["content"].clone();
                }
            }
        }
        let text = rows
            .iter()
            .map(Value::to_string)
            .collect::<Vec<_>>()
            .join("\n")
            + "\n";
        let dir = tempfile::tempdir().unwrap();
        let mut journal = whole(&dir, &text);
        assert_eq!(
            journal.entries(false).unwrap()[0].mid,
            message_hash(&stripped)
        );
        assert_eq!(journal.logged_unlinked.lock().unwrap().len(), 1);
        journal.entries(false).unwrap();
        assert_eq!(journal.logged_unlinked.lock().unwrap().len(), 1);
        assert!(journal
            .response(&message_hash(&stripped))
            .unwrap()
            .is_none());
        assert!(journal
            .display_facts(&message_hash(&stripped))
            .unwrap()
            .model
            .is_empty());

        let reply = json!({"type":"assistant","requestRef":"r3","message":{"id":"msg_three","role":"assistant","model":"third","content":stripped["content"]}});
        std::fs::write(&journal.path, format!("{text}{reply}\n")).unwrap();
        journal.refresh().unwrap();
        let entries = journal.entries(true).unwrap();
        assert_eq!(
            entries
                .iter()
                .map(|entry| entry.mid.clone())
                .collect::<Vec<_>>(),
            [message_hash(&stripped), "msg_three".into()]
        );
        assert!(journal
            .response(&message_hash(&stripped))
            .unwrap()
            .is_none());
        assert_eq!(journal.display_facts("msg_three").unwrap().model, "third");
    }
}

#[test]
fn reused_tool_ids_join_results_to_the_preceding_provider_message() {
    let call = json!({"role":"assistant","content":[{"type":"tool_use","id":"toolu_reused","name":"echo","input":{}}]});
    let result = json!({"role":"user","content":[{"type":"tool_result","tool_use_id":"toolu_reused","content":"ok"}]});
    let mut rows = Vec::new();
    for (mid, second) in [("msg_first", 1), ("msg_second", 3)] {
        rows.push(json!({"type":"api-request","id":mid}));
        rows.push(json!({"type":"assistant","timestamp":format!("2026-01-01T00:00:{second:02}.000Z"),"message":{"id":mid,"role":"assistant","model":"model","content":call["content"]}}));
        rows.push(json!({"type":"user","timestamp":format!("2026-01-01T00:00:{:02}.000Z",second+1),"message":result}));
    }
    let dir = tempfile::tempdir().unwrap();
    let journal = whole(
        &dir,
        &(rows
            .iter()
            .map(Value::to_string)
            .collect::<Vec<_>>()
            .join("\n")
            + "\n"),
    );
    assert_eq!(
        journal.display_facts("msg_first").unwrap().tool_calls[0].finished_at_ms,
        Some(1_767_225_602_000)
    );
    assert_eq!(
        journal.display_facts("msg_second").unwrap().tool_calls[0].finished_at_ms,
        Some(1_767_225_604_000)
    );
}

/// Which answers hold a `tool_use` id, and how each stored result says its call ended:
/// refused by its permission, an error, or a result; a call whose result the file
/// doesn't hold has none.
#[test]
fn a_calls_holders_and_its_stored_result_are_read_from_the_file() {
    let call = |id: &str| json!({"type":"tool_use","id":id,"name":"echo","input":{}});
    let result = |id: &str, error: bool| json!({"role":"user","content":[{"type":"tool_result","tool_use_id":id,"content":"out","is_error":error}]});
    let rows = [
        json!({"type":"api-request","id":"r1"}),
        json!({"type":"assistant","message":{"id":"msg_a","role":"assistant","model":"model","content":[
            call("toolu_ok"), call("toolu_err"), call("toolu_denied"), call("toolu_open"), call("toolu_twice")]}}),
        json!({"type":"user","message":result("toolu_ok", false),"permissionDecision":{"decision":"accept"}}),
        json!({"type":"user","message":result("toolu_err", true)}),
        json!({"type":"user","message":result("toolu_denied", true),"permissionDecision":{"decision":"deny"}}),
        json!({"type":"api-request","id":"r2"}),
        json!({"type":"assistant","message":{"id":"msg_b","role":"assistant","model":"model","content":[call("toolu_twice")]}}),
    ];
    let dir = tempfile::tempdir().unwrap();
    let journal = whole(
        &dir,
        &(rows
            .iter()
            .map(Value::to_string)
            .collect::<Vec<_>>()
            .join("\n")
            + "\n"),
    );
    assert_eq!(journal.tool_use_holders("toolu_ok"), ["msg_a"]);
    assert_eq!(journal.tool_use_holders("toolu_twice"), ["msg_a", "msg_b"]);
    assert!(journal.tool_use_holders("toolu_none").is_empty());
    for (mid, id, stored) in [
        ("msg_a", "toolu_ok", Some(StoredResult::Succeeded)),
        ("msg_a", "toolu_err", Some(StoredResult::Failed)),
        ("msg_a", "toolu_denied", Some(StoredResult::NotExecuted)),
        ("msg_a", "toolu_open", None),
        ("msg_b", "toolu_ok", None),
    ] {
        assert_eq!(
            journal.stored_result(mid, id).unwrap(),
            stored,
            "{mid}/{id}"
        );
    }
    let asked = ["toolu_ok", "toolu_open", "toolu_denied"]
        .map(str::to_owned)
        .into_iter()
        .collect();
    assert_eq!(
        journal.results_among(&asked),
        [
            ("msg_a".to_owned(), "toolu_denied".to_owned()),
            ("msg_a".to_owned(), "toolu_ok".to_owned())
        ]
    );
}

/// The answer a user entry's `tool_result` answers is the one whose result row is among
/// that entry's own rows: an id a later answer reused names the later answer only in the
/// later entry, and two entries with one hash prove neither.
#[test]
fn a_results_answer_is_proven_by_the_entrys_own_rows_not_by_its_id() {
    let call = |id: &str| json!({"type":"tool_use","id":id,"name":"echo","input":{}});
    let result = |id: &str, text: &str| json!({"role":"user","content":[{"type":"tool_result","tool_use_id":id,"content":text}]});
    let answer = |mid: &str, id: &str| json!({"type":"assistant","message":{"id":mid,"role":"assistant","model":"model","content":[call(id)]}});
    let rows = [
        json!({"type":"api-request","id":"r1"}),
        answer("msg_a", "toolu_x"),
        json!({"type":"user","message":result("toolu_x", "first")}),
        json!({"type":"api-request","id":"r2"}),
        answer("msg_b", "toolu_x"),
        json!({"type":"user","message":result("toolu_x", "second")}),
        json!({"type":"api-request","id":"r3"}),
        answer("msg_c", "toolu_y"),
        json!({"type":"user","message":result("toolu_y", "same")}),
        json!({"type":"api-request","id":"r4"}),
        answer("msg_d", "toolu_y"),
        json!({"type":"user","message":result("toolu_y", "same")}),
    ];
    let dir = tempfile::tempdir().unwrap();
    let journal = whole(
        &dir,
        &(rows
            .iter()
            .map(Value::to_string)
            .collect::<Vec<_>>()
            .join("\n")
            + "\n"),
    );
    let hash = |message: Value| message_hash(&message);
    assert_eq!(
        journal.result_answer(&hash(result("toolu_x", "first")), "toolu_x"),
        Some("msg_a".to_owned())
    );
    assert_eq!(
        journal.result_answer(&hash(result("toolu_x", "second")), "toolu_x"),
        Some("msg_b".to_owned())
    );
    assert_eq!(
        journal.result_answer(&hash(result("toolu_y", "same")), "toolu_y"),
        None,
        "one hash, two entries"
    );
    assert_eq!(
        journal.result_answer(&hash(result("toolu_x", "first")), "toolu_y"),
        None
    );
    assert_eq!(
        journal.result_answer(&hash(result("toolu_x", "unknown")), "toolu_x"),
        None
    );
}

#[test]
fn response_ids_come_from_the_transcript_without_entering_the_served_body() {
    let user = json!({"role":"user", "content":[{"type":"text", "text":"question"}]});
    for (request_id, message_id) in [
        (Some("req_native"), Some("msg_native")),
        (None, Some("msg_native")),
        (None, None),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let mut answer = json!({"type":"assistant", "timestamp":"2026-01-01T00:00:02Z", "requestRef":"r1",
            "message":{"role":"assistant", "model":"claude-haiku-5-5", "content":[{"type":"text", "text":"answer"}],
                "stop_reason":"end_turn", "usage":{"input_tokens":11,"output_tokens":7}}});
        if let Some(id) = request_id {
            answer["requestId"] = json!(id);
        }
        if let Some(id) = message_id {
            answer["message"]["id"] = json!(id);
        }
        let text = format!(
            "{}\n{}\n{answer}\n",
            blob(&user),
            request("r1", None, 0, &[&user])
        );
        let journal = whole(&dir, &text);
        let entries = journal.entries(true).unwrap();
        let mid = &entries.last().unwrap().mid;
        let response = journal.response(mid).unwrap().unwrap();
        let facts = response.step_facts(mid);
        assert_eq!(facts.host_request_id.as_deref(), request_id);
        assert_eq!(facts.host_message_id.as_deref(), message_id);
        assert_eq!(
            journal.bodies(&[mid.as_str()]).unwrap()[mid],
            json!({"role":"assistant", "content":[{"type":"text", "text":"answer"}]})
        );
    }
}
