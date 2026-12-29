//! These tests exercise the runner's compaction markers in session files in Claude Code
//! 2.1.318's format.
use super::*;

pub(crate) const MARKER: &str = "<thalamus-marker id=\"m1\" checkpoint=\"7\"/>";

/// A session file being written, one line at a time.
#[derive(Default)]
pub(crate) struct SessionFile {
    pub(crate) lines: Vec<String>,
    clock: u64,
}

fn stamp(second: u64) -> String {
    format!("2026-11-09T10:00:{second:02}.000Z")
}

pub(crate) fn hash(message: &Value) -> String {
    message_hash(message)
}

/// Claude Code's empty `system` message, as every request after a launch's first prompt
/// carries it.
pub(super) fn system() -> Value {
    json!({"role": "system", "content": [], "output_config": {"effort": "medium"}})
}

impl SessionFile {
    fn push(&mut self, line: Value) {
        self.lines.push(line.to_string());
    }

    fn tick(&mut self) -> String {
        self.clock += 1;
        stamp(self.clock)
    }

    /// A user row under `uuid`, child of `parent`.
    pub(super) fn user(&mut self, uuid: &str, parent: Option<&str>, content: Value) {
        let at = self.tick();
        self.push(
            json!({"parentUuid": parent, "type": "user", "uuid": uuid, "timestamp": at,
            "message": {"role": "user", "content": content}}),
        );
    }

    /// An answer's row (one per block, as Claude Code writes them), for request `request`.
    pub(super) fn answer(&mut self, id: &str, request: &str, blocks: &[Value]) {
        for block in blocks {
            let at = self.tick();
            // Members in Claude Code's order, not sorted: what the wire bytes keep.
            self.lines.push(format!(
                "{{\"parentUuid\":null,\"type\":\"assistant\",\"uuid\":\"{id}-{}\",\"timestamp\":\"{at}\",\"requestRef\":\"{request}\",\"message\":{{\"id\":\"{id}\",\"type\":\"message\",\"role\":\"assistant\",\"model\":\"claude-haiku-5-5\",\"content\":[{}],\"stop_reason\":null,\"usage\":{{\"input_tokens\":4,\"cache_read_input_tokens\":900,\"cache_creation_input_tokens\":100,\"output_tokens\":50}}}}}}",
                self.lines.len(),
                ordered(block)
            ));
        }
    }

    /// A request blob, its message's members in Claude Code's order: role, content, then
    /// any other.
    pub(super) fn blob(&mut self, message: &Value) {
        let mut members = vec![
            format!("\"role\":{}", message["role"]),
            format!("\"content\":{}", message["content"]),
        ];
        for (key, value) in message.as_object().unwrap() {
            if key != "role" && key != "content" {
                members.push(format!("{}:{value}", Value::String(key.clone())));
            }
        }
        self.lines.push(format!(
            "{{\"type\":\"api-request-blob\",\"hash\":\"{}\",\"message\":{{{}}}}}",
            hash(message),
            members.join(",")
        ));
    }

    pub(super) fn request(&mut self, id: &str, base: Option<&str>, keep: usize, tail: &[&Value]) {
        let at = self.tick();
        let tail: Vec<String> = tail.iter().map(|message| hash(message)).collect();
        self.push(
            json!({"type": "api-request", "id": id, "base": base, "keep": keep,
            "tail": tail, "timestamp": at, "params": {"max_tokens": 128000}}),
        );
    }

    /// `/compact <marker>` as Claude Code 2.1.318 stores it once the module's Claude Code
    /// plugin answered the command's hook with the marker: the boundary, the marker's row,
    /// and the command's three records.
    pub(super) fn compact(&mut self, boundary: &str, marker: &str) {
        let at = self.tick();
        self.push(
            json!({"parentUuid": null, "type": "system", "subtype": "compact_boundary",
            "uuid": boundary, "timestamp": at, "content": "Conversation compacted"}),
        );
        self.user(&format!("{boundary}-marker"), Some(boundary), json!(marker));
        self.user(&format!("{boundary}-caveat"), None, json!(marker::CAVEAT));
        self.user(
            &format!("{boundary}-command"),
            None,
            json!(marker::command_record(marker)),
        );
        self.user(
            &format!("{boundary}-stdout"),
            None,
            json!(marker::COMPACTED),
        );
    }

    pub(crate) fn text(&self) -> String {
        self.lines.iter().map(|line| format!("{line}\n")).collect()
    }

    fn journal(&self, dir: &tempfile::TempDir) -> Journal {
        let path = dir.path().join("session.jsonl");
        std::fs::write(&path, self.text()).unwrap();
        let mut journal = Journal::new(&path);
        journal.refresh().unwrap();
        journal
    }
}

/// `block` as JSON text with its members in the order a Claude Code block has them.
fn ordered(block: &Value) -> String {
    match block["type"].as_str() {
        Some("tool_use") => format!(
            "{{\"type\":\"tool_use\",\"id\":{},\"name\":{},\"input\":{}}}",
            block["id"], block["name"], block["input"]
        ),
        _ => format!("{{\"type\":\"text\",\"text\":{}}}", block["text"]),
    }
}

pub(super) fn text(text: &str) -> Value {
    json!({"type": "text", "text": text})
}

pub(super) fn assistant(blocks: &[Value]) -> Value {
    json!({"role": "assistant", "content": blocks})
}

pub(super) fn user(content: Value) -> Value {
    json!({"role": "user", "content": content})
}

/// The first message Claude Code sends after `marker`, merged with the command's records
/// and the next prompt.
pub(super) fn merged(marker: &str, prompt: &str) -> Value {
    user(json!([
        text(&format!("{marker}\n")),
        text(&format!("{}\n", marker::CAVEAT)),
        text(&format!("{}\n", marker::command_record(marker))),
        text(&format!("{}\n", marker::COMPACTED)),
        text(prompt),
    ]))
}

/// A session of three turns (the second calling a tool), then the runner's marker, then a
/// turn after it. Answers the file and the messages, in history order.
pub(crate) fn compacted() -> (SessionFile, Vec<Value>) {
    let mut file = SessionFile::default();
    let u1 = user(json!("first prompt"));
    let a1 = assistant(&[text("Answer one.")]);
    let u2 = user(json!("second prompt"));
    let call = json!({"type": "tool_use", "id": "toolu_1", "name": "mcp__thalamus__echo", "input": {"text": "hi"}});
    let a2 = assistant(&[text("Calling."), call.clone()]);
    let result = user(json!([{"type": "tool_result", "tool_use_id": "toolu_1",
        "content": [{"type": "text", "text": "echo: hi"}]}]));
    let a3 = assistant(&[text("Done.")]);
    let m = merged(MARKER, "after the marker");
    let u4 = user(json!("after the marker"));
    let a4 = assistant(&[text("Answer four.")]);
    file.user("u1", None, json!("first prompt"));
    file.blob(&system());
    file.request("r1", None, 0, &[&u1, &system()]);
    file.answer("msg_1", "r1", &[text("Answer one.")]);
    file.user("u2", None, json!("second prompt"));
    file.request("r2", Some("r1"), 2, &[&a1, &u2]);
    file.answer("msg_2", "r2", &[text("Calling."), call]);
    file.user("tr", None, result["content"].clone());
    file.request("r3", Some("r2"), 4, &[&a2, &result]);
    file.answer("msg_3", "r3", &[text("Done.")]);
    file.compact("b1", MARKER);
    file.user("u4", None, json!("after the marker"));
    file.blob(&m);
    file.request("r4", None, 0, &[&m, &system()]);
    file.answer("msg_4", "r4", &[text("Answer four.")]);
    let history = vec![u1, system(), a1, u2, a2, result, a3, u4, system(), a4];
    (file, history)
}

fn mids(entries: &[EntryRef]) -> Vec<String> {
    entries.iter().map(|entry| entry.mid.clone()).collect()
}

/// The ids the compacted session's history names its messages by: answers by their
/// provider ids, other messages by content hash, a repeat counted across the marker.
pub(crate) fn expected_mids(history: &[Value]) -> Vec<String> {
    let mut mids: Vec<String> = history.iter().map(hash).collect();
    for (at, id) in [(2, "msg_1"), (4, "msg_2"), (6, "msg_3"), (9, "msg_4")] {
        mids[at] = id.to_owned();
    }
    mids[8] = format!("{}.1", hash(&system()));
    mids
}

/// After the marker, the newest request carries only what follows it, yet the history
/// still holds every message before it with the ids and positions it had, then the first
/// prompt after it without the marker and the command's records, numbered on.
#[test]
fn the_history_runs_on_across_a_marker() {
    let dir = tempfile::tempdir().unwrap();
    let (file, history) = compacted();
    let journal = file.journal(&dir);
    let entries = journal.entries(true).unwrap();
    assert_eq!(mids(&entries), expected_mids(&history));
    let hashes: Vec<String> = entries
        .iter()
        .map(|entry| entry.body_hash.clone())
        .collect();
    assert_eq!(hashes, history.iter().map(hash).collect::<Vec<_>>());
    // Before the turn's answer is taken, the history ends with the request.
    assert_eq!(
        mids(&journal.entries(false).unwrap()),
        expected_mids(&history)[..9]
    );
    // What the history held before the marker is what it holds now.
    let before = file
        .lines
        .iter()
        .take_while(|line| !line.contains("compact_boundary"))
        .map(|line| format!("{line}\n"))
        .collect::<String>();
    let dir_before = tempfile::tempdir().unwrap();
    std::fs::write(dir_before.path().join("session.jsonl"), before).unwrap();
    let mut earlier = Journal::new(dir_before.path().join("session.jsonl"));
    earlier.refresh().unwrap();
    assert_eq!(
        earlier.entries(true).unwrap(),
        entries[..7].to_vec(),
        "the entries before the marker kept their ids"
    );
    // The prompt after the marker is served as it was sent, never with the marker.
    let first = &entries[7].mid;
    let bodies = journal.bodies(&[first]).unwrap();
    assert_eq!(
        bodies[first],
        json!({"role": "user", "content": "after the marker"})
    );
    let all: Vec<&str> = entries.iter().map(|entry| entry.mid.as_str()).collect();
    let served = journal
        .bodies(&all)
        .unwrap()
        .values()
        .map(Value::to_string)
        .collect::<String>();
    assert!(!served.contains("thalamus-marker"), "{served}");
    assert!(!served.contains("local-command"), "{served}");
}

/// A reader started afresh (a module restart) and one that read the file as it was
/// written name the same history, and a `--resume` after the marker, which starts its
/// request from the boundary again, adds only its new messages.
#[test]
fn the_history_is_named_alike_read_whole_or_line_by_line_and_after_a_resume() {
    let dir = tempfile::tempdir().unwrap();
    let (mut file, mut history) = compacted();
    let path = dir.path().join("session.jsonl");
    let mut live = Journal::new(&path);
    let mut written = String::new();
    for line in &file.lines {
        written.push_str(line);
        written.push('\n');
        std::fs::write(&path, &written).unwrap();
        live.refresh().unwrap();
    }
    let whole_dir = tempfile::tempdir().unwrap();
    let whole = file.journal(&whole_dir);
    assert_eq!(live.entries(true).unwrap(), whole.entries(true).unwrap());
    // The resumed process's first request starts from the boundary: the merged message,
    // the system message, the turn after the marker and the new prompt.
    let m = merged(MARKER, "after the marker");
    let a4 = assistant(&[text("Answer four.")]);
    let u5 = user(json!("after the resume"));
    file.user("u5", None, json!("after the resume"));
    file.request("r5", None, 0, &[&m, &system(), &a4, &u5]);
    history.push(u5);
    let resumed_dir = tempfile::tempdir().unwrap();
    let resumed = file.journal(&resumed_dir);
    let mut expected = expected_mids(&history[..10]);
    expected.push(hash(&history[10]));
    assert_eq!(mids(&resumed.entries(false).unwrap()), expected);
}

/// A repeat of an earlier message has the time of the request that first carried it, not the
/// time of the message it repeats, on both sides of a marker.
#[test]
fn a_repeated_message_has_its_own_time() {
    let dir = tempfile::tempdir().unwrap();
    let mut file = SessionFile::default();
    let (go, done) = (user(json!("go on")), assistant(&[text("Done.")]));
    let next = user(json!("and now?"));
    for message in [&go, &done, &next] {
        file.blob(message);
    }
    file.request("r1", None, 0, &[&go]); // second 1
    file.request("r2", Some("r1"), 1, &[&done, &next]); // second 2
    file.request("r3", Some("r2"), 3, &[&done, &go]); // second 3
                                                      // The same history, sent again as a whole, keeps its times.
    file.request("r4", None, 0, &[&go, &done, &next, &done, &go]); // second 4
    let times = |journal: &Journal| -> Vec<u64> {
        let rows = journal.transcript(true, None).unwrap().unwrap();
        rows.iter()
            .filter(|row| row["type"] == "message")
            .map(|row| row["time"]["created"].as_u64().unwrap() / 1_000 % 60)
            .collect()
    };
    assert_eq!(times(&file.journal(&dir)), [1, 2, 2, 3, 3]);

    file.compact("b1", MARKER); // seconds 5 to 9
    file.request("r5", None, 0, &[&go, &done]); // second 10
    assert_eq!(times(&file.journal(&dir)), [1, 2, 2, 3, 3, 10, 10]);
}

/// The compaction's transcript: one row per message, with its served body and time (and
/// an answer's usage), and the marker's row where the marker stands, which names the
/// marker Claude Code wrote. A read after a message starts after it.
#[test]
fn the_transcript_holds_the_marker_where_it_stands() {
    let dir = tempfile::tempdir().unwrap();
    let (file, history) = compacted();
    let journal = file.journal(&dir);
    let rows = journal.transcript(true, None).unwrap().unwrap();
    let ids: Vec<&str> = rows.iter().map(|row| row["id"].as_str().unwrap()).collect();
    let mut expected = expected_mids(&history);
    expected.insert(7, "b1".to_owned());
    assert_eq!(ids, expected);
    assert_eq!(rows[7]["type"], "compaction");
    assert_eq!(rows[7]["marker"], MARKER);
    assert_eq!(journal.markers(), [MARKER]);
    for row in rows.iter().filter(|row| row["type"] == "message") {
        assert!(row["time"]["created"].as_u64().is_some(), "{row}");
    }
    assert_eq!(
        rows[8]["message"],
        json!({"role": "user", "content": "after the marker"})
    );
    assert_eq!(
        rows[2]["usage"]["cache_read_input_tokens"], 900,
        "{}",
        rows[2]
    );
    assert_eq!(rows[2]["model"], "claude-haiku-5-5");
    // The answer's tool call under the name the model sees.
    assert_eq!(rows[4]["message"]["content"][1]["name"], "echo");
    let after = journal.transcript(true, Some("msg_3")).unwrap().unwrap();
    assert_eq!(after[..], rows[7..]);
    let after_marker = journal.transcript(true, Some("b1")).unwrap().unwrap();
    assert_eq!(after_marker[..], rows[8..]);
    assert_eq!(journal.transcript(true, Some("nowhere")).unwrap(), None);
    // Mapped, the marker is no entry, and the entries run on.
    let entries =
        crate::neutral::claude_code::entries(&rows, 1, &crate::neutral::Known::default()).unwrap();
    assert_eq!(entries.len(), 10);
    assert_eq!(entries[7].ordinal, 8);
    assert_eq!(entries[7].mid, expected_mids(&history)[7]);
}

/// A prompt sent after the marker lands in the entry the history names it by, not in the
/// merged message Claude Code sent.
#[test]
fn a_prompt_after_the_marker_lands_in_its_own_entry() {
    let dir = tempfile::tempdir().unwrap();
    let (file, history) = compacted();
    let journal = file.journal(&dir);
    assert_eq!(
        journal.landing("u4", "after the marker", &[]).unwrap(),
        Some(hash(&history[7]))
    );
    assert_eq!(
        journal.landing("u2", "second prompt", &[]).unwrap(),
        Some(hash(&history[3]))
    );
    // A prompt after the marker repeating one from before it is that message's next
    // repeat, counted across the marker, as the history names it.
    let mut file = SessionFile::default();
    let first = user(json!("the same words"));
    file.user("p1", None, json!("the same words"));
    file.blob(&system());
    file.request("q1", None, 0, &[&first, &system()]);
    file.answer("msg_a", "q1", &[text("An answer.")]);
    file.compact("b1", MARKER);
    file.user("p2", None, json!("the same words"));
    let m = merged(MARKER, "the same words");
    file.blob(&m);
    file.request("q2", None, 0, &[&m, &system()]);
    let repeated = tempfile::tempdir().unwrap();
    let journal = file.journal(&repeated);
    let repeat = format!("{}.1", hash(&first));
    let prompt = crate::claude_code::gateway::turn_prompt(&json!({"messages": [m]})).unwrap();
    assert_eq!(journal.request_user_mid(&prompt), repeat);
    assert_eq!(journal.request_note_anchor(&repeat), Some(prompt));
    assert_eq!(journal.request_note_anchor(&hash(&first)), None);
    assert_eq!(journal.entries(false).unwrap()[3].mid, repeat);
    assert_eq!(
        journal.landing("p2", "the same words", &[]).unwrap(),
        Some(repeat)
    );
    assert_eq!(
        journal.landing("p1", "the same words", &[]).unwrap(),
        Some(hash(&first))
    );
}

#[test]
fn a_mid_turn_prompt_lands_on_the_entry_holding_the_tool_result_and_its_words() {
    use crate::claude_code::stream::prompt_text::{STEER_TAIL, STEER_WRAPPER};
    let mut file = SessionFile::default();
    let first = user(json!("start work"));
    file.user("original", None, first["content"].clone());
    file.request("q1", None, 0, &[&first]);
    let call = json!({"type":"tool_use", "id":"toolu_1", "name":"echo", "input":{}});
    file.answer("msg_a", "q1", std::slice::from_ref(&call));
    let result = json!({"type":"tool_result", "tool_use_id":"toolu_1", "content":"done"});
    file.user("result", None, json!([result]));
    file.push(json!({"type":"attachment", "attachment":{
        "type":"queued_command", "source_uuid":"steer", "prompt":"go on", "hostsOwnTurn":true,
    }}));
    let merged = user(json!([
        result,
        text(&format!("{STEER_WRAPPER}go on{STEER_TAIL}"))
    ]));
    let answer = json!({"role":"assistant", "content":[call]});
    file.blob(&merged);
    file.request("q2", Some("q1"), 1, &[&answer, &merged]);
    let dir = tempfile::tempdir().unwrap();
    let journal = file.journal(&dir);
    let mid = hash(&merged);
    assert_eq!(journal.landing("steer", "go on", &[]).unwrap(), Some(mid));
    assert_eq!(journal.landing("not-queued", "go on", &[]).unwrap(), None);
}

#[test]
fn a_nested_steer_requires_the_queued_commands_exact_rendered_block() {
    let wrapper = "<system-reminder>\nNotice: check both results\n</system-reminder>";
    let mut file = SessionFile::default();
    let first = user(json!("start work"));
    file.user("original", None, first["content"].clone());
    file.request("q1", None, 0, &[&first]);
    let calls = ["a", "b"].map(|id| json!({"type":"tool_use","id":id,"name":"echo","input":{}}));
    file.answer("msg_a", "q1", &calls);
    let answer = json!({"role":"assistant","content":calls});
    let merged = user(json!([
        {"type":"tool_result","tool_use_id":"a","content":[text("check both results")]},
        {"type":"tool_result","tool_use_id":"b","content":[text("answer"),text(wrapper)]}
    ]));
    file.user("result", None, merged["content"].clone());
    for (uuid, rendered) in [
        ("queued", wrapper),
        ("other", "different: check both results"),
    ] {
        file.push(
            json!({"type":"attachment","attachment":{"type":"queued_command",
            "source_uuid":uuid,"prompt":"check both results"},"renderedRole":"system",
            "rendered":[{"content":rendered}]}),
        );
    }
    file.blob(&merged);
    file.request("q2", Some("q1"), 1, &[&answer, &merged]);
    let dir = tempfile::tempdir().unwrap();
    let journal = file.journal(&dir);
    for uuid in ["other", "result", "not-queued"] {
        assert_eq!(
            journal.landing(uuid, "check both results", &[]).unwrap(),
            None
        );
    }
    assert_eq!(journal.landing("queued", "check both", &[]).unwrap(), None);
    assert_eq!(
        journal
            .landing("queued", "check both results", &[])
            .unwrap(),
        Some(hash(&merged))
    );
}

/// The gateway's question: which entry each message of a request is. The request after
/// the marker, with the messages before it put back, lines up with the history's end; its
/// newest message, not journalled yet, is unknown.
#[test]
fn a_requests_messages_are_known_by_their_hashes() {
    let dir = tempfile::tempdir().unwrap();
    let (file, history) = compacted();
    let mut journal = file.journal(&dir);
    let mut hashes: Vec<String> = history[4..9].iter().map(hash).collect();
    hashes.push(hash(&user(json!("not journalled yet"))));
    let known = journal.known(false, &hashes).unwrap();
    let mids = expected_mids(&history);
    let found: Vec<Option<(String, u64)>> = known
        .iter()
        .map(|entry| {
            entry
                .as_ref()
                .map(|entry| (entry.mid.clone(), entry.ordinal))
        })
        .collect();
    assert_eq!(
        found,
        [
            Some((mids[4].clone(), 5)),
            Some((mids[5].clone(), 6)),
            Some((mids[6].clone(), 7)),
            Some((mids[7].clone(), 8)),
            Some((mids[8].clone(), 9)),
            None,
        ]
    );
    let parts: Vec<Vec<Option<String>>> = known
        .iter()
        .flatten()
        .map(|entry| entry.parts.clone())
        .collect();
    assert_eq!(parts[0], [Some("0".to_owned()), Some("toolu_1".to_owned())]);
    assert_eq!(parts[1], [None]);
    assert_eq!(parts[3], [Some("0".to_owned())]);
    assert_eq!(parts[4], Vec::<Option<String>>::new());
    // The system message's repeat before the marker is another entry: a request holding
    // only the first one lines up there.
    let early = journal
        .known(false, &[hash(&history[0]), hash(&system())])
        .unwrap();
    assert_eq!(early[1].as_ref().unwrap().mid, hash(&system()));
    assert_eq!(early[1].as_ref().unwrap().ordinal, 2);
}

/// What a request after the marker no longer carries, from the applied view's cut to the
/// marker, in the bytes Claude Code sends those messages in: members in its order, its
/// tool names, a one-text user message as its text.
#[test]
fn the_messages_a_marker_cut_off_are_served_in_claude_codes_bytes() {
    let dir = tempfile::tempdir().unwrap();
    let (file, _) = compacted();
    let journal = file.journal(&dir);
    let messages = journal
        .marker_messages(MARKER, Some("msg_1"))
        .unwrap()
        .unwrap();
    let texts: Vec<String> = messages
        .iter()
        .map(|bytes| String::from_utf8(bytes.clone()).unwrap())
        .collect();
    assert_eq!(
        texts,
        [
            r#"{"role":"user","content":"second prompt"}"#,
            r#"{"role":"assistant","content":[{"type":"text","text":"Calling."},{"type":"tool_use","id":"toolu_1","name":"mcp__thalamus__echo","input":{"text":"hi"}}]}"#,
            // This file's row holds its members sorted, and so do these bytes.
            r#"{"role":"user","content":[{"content":[{"text":"echo: hi","type":"text"}],"tool_use_id":"toolu_1","type":"tool_result"}]}"#,
            r#"{"role":"assistant","content":[{"type":"text","text":"Done."}]}"#,
        ]
    );
    // From the history's start when no view cuts, nothing when the cut is past the
    // marker, and refused for a cut the history doesn't hold or a marker never written.
    let all = journal.marker_messages(MARKER, None).unwrap().unwrap();
    assert_eq!(all.len(), 7);
    assert_eq!(
        String::from_utf8(all[1].clone()).unwrap(),
        r#"{"role":"system","content":[],"output_config":{"effort":"medium"}}"#
    );
    assert_eq!(
        journal.marker_messages(MARKER, Some("msg_4")).unwrap(),
        Some(Vec::new())
    );
    assert!(journal.marker_messages(MARKER, Some("nowhere")).is_err());
    let other = "<thalamus-marker id=\"m2\" checkpoint=\"7\"/>";
    assert_eq!(journal.marker_messages(other, None).unwrap(), None);
}

/// A request after a marker asks for the messages the marker cut off at every step. A
/// read that names the same messages answers them without reading their lines again; a
/// read from another cut reads the lines it hasn't read.
#[test]
fn a_repeated_marker_read_reads_no_line_again() {
    use std::sync::atomic::Ordering::Relaxed;
    let dir = tempfile::tempdir().unwrap();
    let (file, _) = compacted();
    let journal = file.journal(&dir);
    let first = journal.marker_messages(MARKER, Some("msg_1")).unwrap();
    let read = journal.wire_reads.load(Relaxed);
    assert_eq!(read, 4, "the first read reads each message's line");
    assert_eq!(
        journal.marker_messages(MARKER, Some("msg_1")).unwrap(),
        first
    );
    assert_eq!(
        journal.wire_reads.load(Relaxed),
        read,
        "the same messages are read once"
    );
    let all = journal.marker_messages(MARKER, None).unwrap().unwrap();
    assert_eq!(all.len(), 7);
    assert_eq!(
        journal.wire_reads.load(Relaxed),
        read + 7,
        "another cut reads its messages"
    );
}

/// A boundary with no request since the one before it keeps nothing twice; a boundary
/// whose first message isn't the runner's marker form leaves that message as Claude Code
/// sent it, and names no marker.
#[test]
fn a_second_boundary_keeps_nothing_twice_and_a_foreign_one_names_no_marker() {
    let dir = tempfile::tempdir().unwrap();
    let (mut file, history) = compacted();
    let second = "<thalamus-marker id=\"m2\" checkpoint=\"9\"/>";
    file.compact("b2", second);
    file.compact("b3", "a summary of Claude Code's own");
    let summary = user(json!([
        text("a summary of Claude Code's own\n"),
        text("next")
    ]));
    file.blob(&summary);
    file.request("r5", None, 0, &[&summary, &system()]);
    let journal = file.journal(&dir);
    let entries = journal.entries(false).unwrap();
    let mut expected = expected_mids(&history);
    expected.push(hash(&summary));
    expected.push(format!("{}.2", hash(&system())));
    assert_eq!(mids(&entries), expected);
    assert_eq!(journal.markers(), [MARKER, second]);
}

/// Claude Code puts its effort control after the first message it sends of a moved chat.
/// The move's list numbers the messages on both sides of it without a gap, so the control is
/// no entry there, with a marker in front of the first message or none. One that a later
/// change of the effort adds is an entry, as in any chat.
#[test]
fn an_effort_control_between_messages_moved_after_a_border_is_no_entry() {
    let moved = [
        user(json!([text("first")])),
        assistant(&[text("second")]),
        user(json!([text("third")])),
        assistant(&[text("fourth")]),
    ];
    for (marked, listed) in [(true, true), (false, true), (true, false), (false, false)] {
        let mut file = SessionFile::default();
        let mut first = moved[0].clone();
        for message in &moved {
            file.blob(message);
        }
        if marked {
            file.compact("b1", MARKER);
            first = merged(MARKER, "first");
        }
        let tail: Vec<String> = moved.iter().map(hash).collect();
        let mut record = json!({"type": "api-request", "id": "move", "base": null, "keep": 0,
            "tail": tail, "querySource": crate::claude_code::journal::MOVE_IN_REQUEST_SOURCE,
            "timestamp": stamp(1)});
        if listed {
            record["movedAfterBorder"] = json!(true);
        }
        file.push(record);

        let (prompt, next) = (
            user(json!([text("a prompt")])),
            user(json!([text("the next prompt")])),
        );
        file.user("p1", None, json!([text("a prompt")]));
        for message in [&first, &system(), &prompt] {
            file.blob(message);
        }
        file.request(
            "r1",
            None,
            0,
            &[&first, &system(), &moved[1], &moved[2], &moved[3], &prompt],
        );
        // The first prompt got no answer, so the next one follows right after what was sent.
        file.user("p2", None, json!([text("the next prompt")]));
        file.blob(&next);
        file.request("r2", Some("r1"), 6, &[&next, &system()]);

        let dir = tempfile::tempdir().unwrap();
        let mut journal = file.journal(&dir);
        let mut expected: Vec<String> = moved.iter().map(hash).collect();
        expected.extend([&prompt, &next].map(hash));
        let control = hash(&system());
        if listed {
            expected.push(control.clone());
        } else {
            expected.insert(1, control.clone());
            expected.push(format!("{control}.1"));
        }
        assert_eq!(
            mids(&journal.entries(false).unwrap()),
            expected,
            "marked {marked}, listed {listed}"
        );
        assert_eq!(
            journal.landing("p2", "the next prompt", &[]).unwrap(),
            Some(hash(&next)),
            "marked {marked}, listed {listed}"
        );
        // Claude Code sends the compaction marker's text and the first message as one. The
        // gateway takes the marker's text off before it asks, so this asks without it too.
        let sent = [&moved[0], &system(), &moved[1], &moved[2]].map(hash);
        let known = journal.known(false, &sent).unwrap();
        let third = known[3].as_ref().unwrap();
        assert_eq!(third.mid, hash(&moved[2]));
        assert_eq!(third.ordinal, if listed { 3 } else { 4 });
    }
}

/// A harness move writes user messages in a row as the one message that Claude Code makes of
/// them. The history has each of them, also as the first message after the marker, and when
/// Claude Code writes that message's blob only after the request that names it.
#[test]
fn messages_that_a_move_wrote_into_one_row_are_entries_of_their_own() {
    let apart = [
        user(json!([text("first")])),
        user(json!([text("second"), text("and more")])),
        user(json!([text("third")])),
    ];
    let one = user(json!([
        text("first"),
        text("second"),
        text("and more"),
        text("third")
    ]));
    let reply = assistant(&[text("fourth")]);
    let prompt = user(json!([text("a prompt")]));
    for late in [false, true] {
        let mut file = SessionFile::default();
        file.compact("b1", MARKER);
        let pieces = json!([1, 2, 1]);
        file.push(
            json!({"parentUuid": null, "type": "user", "uuid": "m1", "timestamp": stamp(1),
            "message": one, "movedPieces": pieces}),
        );
        file.push(
            json!({"type": "api-request-blob", "hash": hash(&one), "message": one,
            "movedPieces": pieces}),
        );
        file.push(
            json!({"parentUuid": "m1", "type": "assistant", "uuid": "m2", "timestamp": stamp(1),
            "message": reply}),
        );
        file.push(
            json!({"type": "api-request", "id": "move", "base": null, "keep": 0,
            "tail": [hash(&one), hash(&reply)], "movedAfterBorder": true,
            "querySource": crate::claude_code::journal::MOVE_IN_REQUEST_SOURCE,
            "timestamp": stamp(2)}),
        );
        let moved: Vec<String> = apart.iter().chain([&reply]).map(hash).collect();
        let dir = tempfile::tempdir().unwrap();
        assert_eq!(
            mids(&file.journal(&dir).entries(false).unwrap()),
            moved,
            "late {late}"
        );

        let mut first = merged(MARKER, "first");
        let blocks = first["content"].as_array_mut().unwrap();
        blocks.extend(one["content"].as_array().unwrap()[1..].iter().cloned());
        file.user("p1", None, json!([text("a prompt")]));
        file.blob(&system());
        if !late {
            file.blob(&first);
        }
        file.request("r1", None, 0, &[&first, &system(), &reply, &prompt]);
        if late {
            file.blob(&first);
        }
        let mut journal = file.journal(&dir);
        let mut expected = moved;
        expected.push(hash(&prompt));
        assert_eq!(
            mids(&journal.entries(false).unwrap()),
            expected,
            "late {late}"
        );
        let rows = journal.transcript(false, None).unwrap().unwrap();
        let read: Vec<_> = rows
            .iter()
            .filter(|row| row["type"] != "compaction")
            .map(|row| row["message"]["content"].clone())
            .collect();
        let shown = apart.iter().chain([&reply, &prompt]);
        let shown: Vec<_> = shown
            .map(|message| served_form(message)["content"].clone())
            .collect();
        assert_eq!(read, shown, "late {late}");
        assert_eq!(
            journal.landing("p1", "a prompt", &[]).unwrap(),
            Some(hash(&prompt)),
            "late {late}"
        );

        let sent = [&one, &system(), &reply, &prompt].map(hash);
        assert_eq!(
            journal.moved_pieces(&sent),
            [Some(vec![1, 2, 1]), None, None, None]
        );
        let known = journal.known(false, &sent).unwrap();
        let ordinals: Vec<_> = known.iter().flatten().map(|entry| entry.ordinal).collect();
        assert_eq!(ordinals, [1, 0, 4, 5], "late {late}");
    }
}
