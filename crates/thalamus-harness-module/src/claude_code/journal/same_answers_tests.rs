//! Every answer the journal gives over long generated session files must stay as it is: the
//! names of a session's messages are stored elsewhere and are part of what the model's provider
//! caches. The answers are held as digests, taken while the journal's tables still stored each
//! hash and id wherever they were used.
//!
//! A new member of a type that an answer holds (such as the display facts) changes the digests,
//! too. Then print the answers before and after the change and compare them; only when nothing
//! else differs, take the new digests over.
use super::compaction_tests::{self as files, SessionFile};
use super::lockstep_tests::Gen;
use super::*;
use std::fmt::Debug;

/// A session of `turns` turns: few distinct texts, so prompts and answers repeat within and
/// across compactions; calls, now and then under an id another answer used; a turn that is
/// edited and sent again from an earlier message; one that forks off an older request; a
/// resume that sends everything again; answers in several rows, of thinking alone, or known
/// only from a blob; prompts written as attachments; compactions with the runner's marker and
/// with a summary of Claude Code's own.
fn long_session(seed: u64, turns: usize) -> String {
    let mut gen = Gen::new(seed);
    let mut file = SessionFile::default();
    let system = files::system();
    file.blob(&system);
    let prompts = ["go on", "again", "and then?", "why", "/etc is a folder"];
    let answers = ["Done.", "OK.", "Sure.", "It is as you say."];
    // The requests since the newest boundary, each with all of its messages.
    let mut requests: Vec<(String, Vec<Value>)> = Vec::new();
    let mut messages: Vec<Value> = Vec::new();
    let mut marker: Option<String> = None;
    let send = |file: &mut SessionFile,
                requests: &mut Vec<(String, Vec<Value>)>,
                messages: &[Value],
                base: Option<usize>| {
        let id = format!("req_{}", file.lines.len());
        let (base, keep) = match base.map(|at| &requests[at]) {
            Some((base, sent)) => {
                let same = sent.iter().zip(messages).take_while(|(a, b)| a == b);
                (Some(base.clone()), same.count())
            }
            None => (None, 0),
        };
        let tail: Vec<&Value> = messages[keep..].iter().collect();
        file.request(&id, base.as_deref(), keep, &tail);
        requests.push((id.clone(), messages.to_vec()));
        id
    };
    for turn in 0..turns {
        let said = prompts[gen.below(prompts.len())];
        let uuid = format!("prompt-{turn}");
        for _ in 0..gen.below(3) {
            file.lines
                .push(json!({"type": "queue-operation", "operation": "dequeue"}).to_string());
        }
        if gen.chance(10) {
            file.lines.push(
                json!({"type": "attachment", "attachment":
                {"type": "queued_command", "source_uuid": uuid, "prompt": said}})
                .to_string(),
            );
        }
        file.user(&uuid, None, json!(said));
        let mut base = requests.len().checked_sub(1);
        match marker.take() {
            Some(text) => {
                let first = files::merged(&text, said);
                file.blob(&first);
                messages = vec![first, system.clone()];
            }
            None => {
                let change = gen.below(20);
                if change == 0 && messages.len() > 4 {
                    // Edited: back to an earlier message, and on from there.
                    messages.truncate(1 + gen.below(messages.len() - 1));
                } else if change == 1 && requests.len() > 3 {
                    // A fork off an older request.
                    let at = gen.below(requests.len());
                    messages = requests[at].1.clone();
                    base = Some(at);
                } else if change == 2 {
                    base = None;
                }
                messages.push(files::user(json!(said)));
                if messages.len() == 1 {
                    messages.push(system.clone());
                }
            }
        }
        let request = send(&mut file, &mut requests, &messages, base);
        let mut blocks = vec![files::text(answers[gen.below(answers.len())])];
        if gen.chance(20) {
            blocks.insert(
                0,
                json!({"type": "thinking", "thinking": "Hm.", "signature": "s"}),
            );
        }
        let call = match gen.below(5) {
            0 => Some(format!("toolu_{turn}")),
            1 => Some("toolu_again".to_owned()),
            _ => None,
        };
        if let Some(call) = &call {
            blocks.push(json!({"type": "tool_use", "id": call,
                "name": "mcp__thalamus__echo", "input": {"text": "hi"}}));
        }
        if gen.chance(5) {
            blocks.truncate(1);
        }
        let answer = files::assistant(&blocks);
        for block in &blocks {
            file.lines.push(
                json!({"type": "assistant", "uuid": format!("row-{turn}"),
                "timestamp": "2026-11-09T10:00:00.000Z", "requestRef": request,
                "message": {"id": format!("msg_{turn}"), "role": "assistant",
                    "model": "claude-haiku-5-5", "content": [block], "stop_reason": "end_turn",
                    "usage": {"input_tokens": turn, "output_tokens": 5}}})
                .to_string(),
            );
        }
        messages.push(answer.clone());
        if let Some(call) = call.filter(|_| blocks.last().unwrap()["type"] == "tool_use") {
            let result = json!([{"type": "tool_result", "tool_use_id": call,
                "is_error": gen.chance(20), "content": [files::text("echo: hi")]}]);
            file.user(&format!("result-{turn}"), None, result.clone());
            messages.push(files::user(result));
            let request = send(
                &mut file,
                &mut requests,
                &messages,
                requests_last(&messages),
            );
            let done = [files::text(answers[gen.below(answers.len())])];
            file.answer(&format!("msg_{turn}_after"), &request, &done);
            messages.push(files::assistant(&done));
        }
        if gen.chance(8) {
            let known = files::assistant(&[files::text(answers[gen.below(answers.len())])]);
            file.blob(&known);
            messages.push(known);
        }
        if gen.chance(4) {
            let text = if gen.chance(80) {
                marker::text(&format!("m{turn}"), 7)
            } else {
                "a summary of Claude Code's own".to_owned()
            };
            file.compact(&format!("boundary-{turn}"), &text);
            requests.clear();
            messages.clear();
            marker = Some(text);
        }
    }
    // The helper's clock has no minutes.
    let lines = file.lines.iter().enumerate().map(|(at, line)| {
        let time = format!(
            "2026-11-{:02}T{:02}:{:02}:{:02}.000Z",
            1 + at / 86_400,
            at / 3_600 % 24,
            at / 60 % 60,
            at % 60
        );
        match line.find("\"timestamp\":\"") {
            Some(from) => {
                let from = from + "\"timestamp\":\"".len();
                let to = from + line[from..].find('"').unwrap();
                format!("{}{time}{}\n", &line[..from], &line[to..])
            }
            None => format!("{line}\n"),
        }
    });
    lines.collect()
}

/// The request after a call goes on from none: its messages are sent again from the start
/// when there are few, so both ways occur.
fn requests_last(messages: &[Value]) -> Option<usize> {
    (messages.len() > 6).then_some(0)
}

/// What was answered, and how many answers that were.
struct Answers(Sha256, usize);

impl Answers {
    fn take(&mut self, what: &str, answer: impl Debug) {
        self.0.update(format!("{what} {answer:?}\n").as_bytes());
        self.1 += 1;
    }
}

/// Ask `journal` everything its users ask, about `places` places of the history.
fn ask(journal: &mut Journal, digest: &mut Answers, gen: &mut Gen, places: usize) {
    digest.take("read", journal.read_through());
    digest.take("latest", journal.latest_request().map(str::to_owned));
    digest.take(
        "answered",
        (journal.latest_answered(), journal.wrote_boundary()),
    );
    digest.take(
        "reply",
        journal
            .latest_reply()
            .map(|(mid, blocks)| (mid.to_owned(), blocks)),
    );
    digest.take("markers", journal.markers());
    digest.take("unjournalled", journal.unjournalled(Duration::ZERO));
    let mut entries = Vec::new();
    for with_reply in [false, true] {
        let read = journal.entries(with_reply);
        digest.take("entries", &read);
        entries = read.unwrap_or_default();
    }
    let markers: Vec<String> = journal.markers().into_iter().map(str::to_owned).collect();
    for _ in 0..places {
        let Some(at) = entries
            .len()
            .checked_sub(1)
            .map(|_| gen.below(entries.len()))
        else {
            break;
        };
        let mid = entries[at].mid.clone();
        digest.take(
            "transcript",
            journal.transcript(true, Some(&entries[entries.len() - 1 - at.min(30)].mid)),
        );
        let rows = journal.transcript_rows(true, &[&mid, "nowhere"]);
        digest.take(
            "rows",
            rows.map(|rows| {
                rows.into_iter()
                    .collect::<std::collections::BTreeMap<_, _>>()
            }),
        );
        let bodies = journal.bodies(&[&mid, &entries[at].hash_mid]);
        digest.take(
            "bodies",
            bodies.map(|rows| {
                rows.into_iter()
                    .collect::<std::collections::BTreeMap<_, _>>()
            }),
        );
        digest.take("facts", journal.entry_facts(&mid));
        digest.take("display", journal.display_facts(&mid));
        digest.take("response", journal.response(&mid));
        digest.take("host blocks", journal.host_blocks(&mid));
        let end = (at + 1 + gen.below(40)).min(entries.len());
        let mut sent: Vec<String> = entries[at..end]
            .iter()
            .map(|entry| entry.body_hash.clone())
            .collect();
        digest.take("known", journal.known(true, &sent));
        sent.push(hex(&[7; 32]));
        digest.take("known in part", journal.known(false, &sent));
        if let Some(marker) = markers.get(gen.below(markers.len())) {
            digest.take("marker", journal.marker_messages(marker, Some(&mid)));
        }
        let turn = gen.below(700);
        let body = journal.bodies(&[&mid]).unwrap().remove(&mid);
        digest.take("answers", body.map(|body| journal.answer_ids_of(&body)));
        for call in [format!("toolu_{turn}"), "toolu_again".to_owned()] {
            digest.take("holders", journal.tool_use_holders(&call));
            digest.take(
                "held",
                journal.has_tool_use_holder(&call, &format!("msg_{turn}")),
            );
            digest.take(
                "result",
                journal.stored_result(&format!("msg_{turn}"), &call),
            );
            digest.take(
                "result block",
                journal.result_block(&format!("msg_{turn}"), &call),
            );
            digest.take(
                "result answer",
                journal.result_answer(&entries[at].body_hash, &call),
            );
            digest.take("results", journal.results_among(&[call].into()));
        }
        let prompt = format!("prompt-{turn}");
        digest.take("dequeued", journal.dequeued_before(&prompt));
        for text in ["go on", "again", "why", "nothing of the kind"] {
            digest.take("landing", journal.landing(&prompt, text, &[]));
        }
        if let Some(request) = journal.latest_request().map(str::to_owned) {
            digest.take("request", journal.request_messages(&request));
        }
    }
}

#[test]
fn the_compact_tables_answer_as_the_ones_before_them() {
    let mut now = Vec::new();
    for (seed, turns) in [(1, 700), (2, 700), (3, 60), (4, 60)] {
        let text = long_session(seed, turns);
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("session.jsonl");
        let mut journal = Journal::new(&path);
        let mut digest = Answers(Sha256::new(), 0);
        let mut gen = Gen::new(seed);
        let lines: Vec<&str> = text.split_inclusive('\n').collect();
        let mut written = String::new();
        let step = (lines.len() / 60).max(1);
        for lines in lines.chunks(step) {
            written.extend(lines.iter().copied());
            std::fs::write(&path, &written).unwrap();
            digest.take("refresh", journal.refresh());
            ask(&mut journal, &mut digest, &mut gen, 4);
        }
        let compacted = journal.markers().len();
        let entries = journal.entries(true).map(|entries| entries.len());
        let digest = (hex(&digest.0.finalize().into()), digest.1);
        println!(
            "seed {seed}: {entries:?} entries, {compacted} markers, {} answers: {}",
            digest.1, digest.0
        );
        assert!(
            entries.unwrap() > turns / 2,
            "the history couldn't be read to its end"
        );
        now.push(digest.0);
    }
    assert_eq!(
        now,
        [
            "e3867af74e024834b10ad322aa9c2ea952d32a14ee078cefc34a1ddb2250f538",
            "e8db4e612dd57de6c13dfa29a0c2e1d36c63cfd6f2c6f2f8dbf84956ad4243cd",
            "5c0770e9429f92157adf92943dae678adaadec68ac499852966084b422b0acdf",
            "4b3edee229b71fb05d0567432d368316f653c2b41a06320a1a6a3763468f0303"
        ]
    );
}
