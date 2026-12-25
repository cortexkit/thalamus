//! How much memory the tables of a long session take.
use super::*;
use std::io::{BufWriter, Write};

/// Write a session of `messages` messages with ids as long as Claude Code's: turns of a
/// prompt, an answer with a call, its result and an answer, and a compaction every
/// `compacts` messages.
fn session(path: &Path, messages: usize, compacts: usize) {
    let mut out = BufWriter::new(File::create(path).unwrap());
    let mut line = |line: Value| writeln!(out, "{line}").unwrap();
    let id = |kind: u128, n: usize| {
        uuid::Uuid::from_u128((kind << 100) | (n as u128 * 0x9E37_79B9_7F4A_7C15)).to_string()
    };
    let at = |n: usize| {
        format!(
            "2026-11-{:02}T{:02}:{:02}:{:02}.000Z",
            1 + n / 86_400,
            n / 3_600 % 24,
            n / 60 % 60,
            n % 60
        )
    };
    let (mut base, mut keep): (Option<String>, usize) = (None, 0);
    let mut tail: Vec<String> = Vec::new();
    for turn in 0..messages / 4 {
        let n = 4 * turn;
        if n % compacts == 0 && n > 0 {
            line(
                json!({"parentUuid": null, "type": "system", "subtype": "compact_boundary",
                "uuid": id(9, turn), "timestamp": at(n), "content": "Conversation compacted"}),
            );
            (base, keep) = (None, 0);
            tail.clear();
            // Claude Code merges the first prompt with the rows it writes after a boundary, and
            // stores that message as a blob.
            let first = json!({"role": "user", "content": [{"type": "text", "text": format!("prompt {turn}")}]});
            line(
                json!({"type": "api-request-blob", "hash": message_hash(&first), "message": first}),
            );
        }
        let call = format!("toolu_01{:022}", turn);
        let mut step = |step: usize, asked: Value, answer: Value| {
            let request = id(1, n + step);
            line(
                json!({"parentUuid": id(2, n), "type": "user", "uuid": id(3, n + step),
                "timestamp": at(n), "message": asked}),
            );
            tail.push(message_hash(&asked));
            line(
                json!({"type": "api-request", "id": request, "base": base, "keep": keep,
                "tail": tail, "timestamp": at(n), "params": {"model": "claude-opus-5-5"}}),
            );
            keep += tail.len();
            tail = vec![message_hash(&answer)];
            let mut message = answer;
            message["id"] = json!(format!("msg_01{:022}", n + step));
            message["model"] = json!("claude-opus-5-5");
            line(
                json!({"parentUuid": id(3, n + step), "type": "assistant", "uuid": id(4, n + step),
                "timestamp": at(n), "requestRef": request, "message": message}),
            );
            base = Some(request);
        };
        step(
            0,
            json!({"role": "user", "content": format!("prompt {turn}")}),
            json!({"role": "assistant", "content": [{"type": "tool_use", "id": call, "name": "Read", "input": {"n": turn}}]}),
        );
        step(
            1,
            json!({"role": "user", "content": [{"type": "tool_result", "tool_use_id": call, "content": format!("line {turn}")}]}),
            json!({"role": "assistant", "content": [{"type": "text", "text": format!("answer {turn}")}]}),
        );
    }
}

/// What is kept of each message stays small, however many there are: at 160,000 messages at
/// most 60 MB. The tables that held each hash and id wherever they were used took 1,777 bytes
/// a message.
#[test]
fn a_long_sessions_tables_take_at_most_375_bytes_a_message() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("session.jsonl");
    for (messages, compacts) in [(10_000, 2_000), (160_000, 2_000)] {
        session(&path, messages, compacts);
        let mut journal = Journal::new(&path);
        let started = Instant::now();
        journal.refresh().unwrap();
        let took = started.elapsed();
        assert_eq!(journal.entries(true).unwrap().len(), messages);
        let sizes = journal.heap_sizes();
        let bytes: usize = sizes.iter().map(|(_, bytes, _)| bytes).sum();
        println!(
            "{messages} messages, compacted every {compacts}: read in {took:?}, {bytes} bytes, {} a message: {:?}",
            bytes / messages, &sizes[..12]
        );
        assert!(
            bytes <= 375 * messages,
            "{bytes} bytes for {messages} messages"
        );
    }
}
