//! The reader over session files as Claude Code 2.1.358 writes them around a stop.
use super::*;
use std::io::Write;

const MARKER: &str = "[Request interrupted by user]";

struct File {
    _dir: tempfile::TempDir,
    path: std::path::PathBuf,
    path_before: Vec<String>,
    requests: usize,
}

impl File {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        Self {
            path: dir.path().join("session.jsonl"),
            _dir: dir,
            path_before: Vec::new(),
            requests: 0,
        }
    }

    fn line(&mut self, line: Value) {
        let mut file = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.path)
            .unwrap();
        writeln!(file, "{line}").unwrap();
    }

    fn user(&mut self, uuid: &str, content: Value) {
        self.line(json!({"type": "user", "uuid": uuid, "isSidechain": false,
            "message": {"role": "user", "content": content}}));
    }

    fn marker(&mut self, uuid: &str) {
        self.user(uuid, json!([{"type": "text", "text": MARKER}]));
    }

    /// One finished block of answer `id`, to the newest request.
    fn answer(&mut self, id: &str, block: Value, stop_reason: Option<&str>) {
        let request = format!("req-{}", self.requests);
        self.line(
            json!({"type": "assistant", "uuid": format!("{id}-row"), "isSidechain": false,
            "requestRef": request, "timestamp": "2026-12-24T10:00:00.000Z",
            "message": {"id": id, "role": "assistant", "model": "claude-opus-5-6",
                "content": [block], "stop_reason": stop_reason,
                "usage": {"input_tokens": 7, "output_tokens": 3}}}),
        );
    }

    /// The next request: the first `keep` messages of the one before, then `tail`.
    fn request(&mut self, keep: usize, tail: &[Value]) {
        let base = format!("req-{}", self.requests);
        let hashes: Vec<String> = tail.iter().map(message_hash).collect();
        for (hash, message) in hashes.iter().zip(tail) {
            self.line(json!({"type": "api-request-blob", "hash": hash, "message": message}));
        }
        self.path_before.truncate(keep);
        self.path_before.extend(hashes.iter().cloned());
        let first = self.requests == 0;
        self.requests += 1;
        let mut request = json!({"type": "api-request", "id": format!("req-{}", self.requests),
            "timestamp": "2026-12-24T10:00:01.000Z", "keep": keep, "tail": hashes});
        if !first {
            request["base"] = json!(base);
        }
        self.line(request);
    }

    fn reader(&self) -> Journal {
        let mut reader = Journal::new(&self.path);
        reader.refresh().unwrap();
        reader
    }

    fn reader_leaving_out(&self, ids: &[&str]) -> Journal {
        let mut reader =
            Journal::new(&self.path).leaving_out(ids.iter().map(|id| (*id).to_owned()));
        reader.refresh().unwrap();
        reader
    }
}

fn user(blocks: &[Value]) -> Value {
    json!({"role": "user", "content": blocks})
}

fn text(text: &str) -> Value {
    json!({"type": "text", "text": text})
}

/// The texts of the chat's messages, in order, and that their ids find the same bodies.
fn texts(reader: &Journal) -> Vec<String> {
    let entries = reader.entries(true).unwrap();
    let mids: Vec<&str> = entries.iter().map(|entry| entry.mid.as_str()).collect();
    let bodies = reader.bodies(&mids).unwrap();
    let unique: HashSet<&&str> = mids.iter().collect();
    assert_eq!(unique.len(), mids.len(), "{mids:?}");
    entries
        .iter()
        .map(|entry| {
            let content = &bodies[&entry.mid]["content"];
            match content.as_str() {
                Some(text) => text.to_owned(),
                None => content
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|block| block["text"].as_str().unwrap_or("<block>"))
                    .collect::<Vec<_>>()
                    .join("|"),
            }
        })
        .collect()
}

fn ids(reader: &Journal) -> Vec<String> {
    reader
        .entries(true)
        .unwrap()
        .into_iter()
        .map(|entry| entry.mid)
        .collect()
}

/// A chat with an answered question and a second one, asked.
fn asked() -> File {
    let mut file = File::new();
    file.user("u1", json!("first"));
    file.request(0, &[user(&[text("first")])]);
    file.answer("msg_1", text("one"), Some("end_turn"));
    file.user("u2", json!("second"));
    file.request(
        1,
        &[
            json!({"role": "assistant", "content": [text("one")]}),
            user(&[text("second")]),
        ],
    );
    file
}

#[test]
fn an_answer_stopped_half_way_and_the_sentence_about_it_are_no_messages() {
    let mut file = asked();
    let before = ids(&file.reader());
    file.answer("msg_2", text("half an ans"), None);
    file.marker("m2");
    let mut live = file.reader();
    assert_eq!(
        live.undecided_stop().unwrap(),
        Some(UndecidedStop {
            marker: "m2".into(),
            reply: Some("msg_2".into())
        })
    );
    assert!(live.stop_is_written(false));
    assert!(live.leave_out(["msg_2".to_owned(), "m2".to_owned()]));
    assert_eq!(live.undecided_stop().unwrap(), None);
    assert_eq!(ids(&live), before);

    file.user("u3", json!("third"));
    let whole = user(&[text(&format!("{MARKER}\n")), text("third")]);
    let half = json!({"role": "assistant", "content": [text("half an ans")]});
    // The gateway asks before the file holds the request.
    live.refresh().unwrap();
    let cut = live
        .stop_cut(&message_hash(&whole), Some(&message_hash(&half)))
        .unwrap()
        .unwrap();
    assert!(cut.unfinished);
    assert_eq!(cut.parts.len(), 1);
    assert_eq!(
        (&cut.parts[0].blocks, &cut.parts[0].trims),
        (&vec![1], &vec![])
    );

    assert!(live.stop_is_written(true));
    file.request(3, &[half, whole]);
    live.refresh().unwrap();
    assert_eq!(texts(&live), ["first", "one", "second", "third"]);
    // The next turn carries the row now. The end of its own stop would still need one.
    assert!(live.stop_is_written(true));
    assert!(!live.stop_is_written(false));
    file.answer("msg_3", text("three"), Some("end_turn"));
    file.user("u4", json!("fourth"));
    file.request(
        5,
        &[
            json!({"role": "assistant", "content": [text("three")]}),
            user(&[text("fourth")]),
        ],
    );
    live.refresh().unwrap();
    assert_eq!(
        texts(&live),
        ["first", "one", "second", "third", "three", "fourth"]
    );
    // A reader opened later gives the same messages the same ids.
    let later = file.reader_leaving_out(&["msg_2", "m2"]);
    assert_eq!(ids(&later), ids(&live));
    assert_eq!(ids(&later)[..before.len()], before);
}

#[test]
fn a_prompt_stopped_before_its_answer_began_keeps_its_own_message() {
    let mut file = asked();
    let before = ids(&file.reader());
    file.marker("m2");
    let mut live = file.reader();
    assert_eq!(
        live.undecided_stop().unwrap(),
        Some(UndecidedStop {
            marker: "m2".into(),
            reply: None
        })
    );
    assert!(live.leave_out(["m2".to_owned()]));
    file.user("u3", json!("third"));
    let whole = user(&[
        text("second\n"),
        text(&format!("{MARKER}\n")),
        text("third"),
    ]);
    live.refresh().unwrap();
    let cut = live
        .stop_cut(
            &message_hash(&whole),
            Some(&message_hash(
                &json!({"role": "assistant", "content": [text("one")]}),
            )),
        )
        .unwrap()
        .unwrap();
    assert!(!cut.unfinished);
    let blocks: Vec<_> = cut
        .parts
        .iter()
        .map(|part| (part.blocks.clone(), part.trims.clone()))
        .collect();
    assert_eq!(blocks, [(vec![0], vec![0]), (vec![2], vec![])]);
    file.request(2, &[whole]);
    live.refresh().unwrap();
    assert_eq!(texts(&live), ["first", "one", "second", "third"]);
    assert_eq!(ids(&live)[..before.len()], before);

    // Stopped again before an answer: Claude Code puts all of it into one message.
    file.marker("m3");
    live.refresh().unwrap();
    assert!(live.leave_out(["m3".to_owned()]));
    file.user("u4", json!("fourth"));
    let whole = user(&[
        text("second\n"),
        text(&format!("{MARKER}\n")),
        text("third\n"),
        text(&format!("{MARKER}\n")),
        text("fourth"),
    ]);
    file.request(2, &[whole]);
    live.refresh().unwrap();
    assert_eq!(texts(&live), ["first", "one", "second", "third", "fourth"]);
    let later = file.reader_leaving_out(&["m2", "m3"]);
    assert_eq!(ids(&later), ids(&live));
}

#[test]
fn a_stop_after_a_call_ran_keeps_the_answer_and_the_result() {
    let mut file = asked();
    let call = json!({"type": "tool_use", "id": "toolu_1", "name": "bash", "input": {}});
    file.answer("msg_2", call.clone(), Some("tool_use"));
    let result = json!({"type": "tool_result", "tool_use_id": "toolu_1", "content": "done"});
    file.user("r2", json!([result]));
    file.marker("m2");
    let mut live = file.reader();
    assert_eq!(live.undecided_stop().unwrap().unwrap().reply, None);
    assert!(live.leave_out(["m2".to_owned()]));
    file.user("u3", json!("third"));
    file.request(
        3,
        &[
            json!({"role": "assistant", "content": [call]}),
            user(&[result, text(&format!("{MARKER}\n")), text("third")]),
        ],
    );
    live.refresh().unwrap();
    assert_eq!(
        texts(&live),
        ["first", "one", "second", "<block>", "<block>", "third"]
    );
}

/// The chat's process ended after the stop. The next one writes an answer of its own behind it
/// and sends that too.
#[test]
fn a_stop_stays_out_when_a_new_process_goes_on() {
    let call = json!({"type": "tool_use", "id": "toolu_1", "name": "bash", "input": {}});
    let result = json!({"type": "tool_result", "tool_use_id": "toolu_1", "content": "done"});
    let marker = || text(MARKER);
    let said = |block: Value| json!({"role": "assistant", "content": [block]});
    // What the stopped turn left, what of it the request says, and what of that the chat has.
    type Case = (
        Option<(Value, bool)>,
        Vec<Value>,
        Vec<Value>,
        Vec<&'static str>,
    );
    let cases: [Case; 3] = [
        (
            Some((text("half an ans"), false)),
            vec![],
            vec![
                user(&[text("second")]),
                said(text("half an ans")),
                user(&[marker()]),
            ],
            vec!["second"],
        ),
        (
            None,
            vec![],
            vec![user(&[text("second\n"), marker()])],
            vec!["second"],
        ),
        (
            Some((call.clone(), true)),
            vec![result.clone()],
            vec![
                user(&[text("second")]),
                said(call),
                user(&[result, marker()]),
            ],
            vec!["second", "<block>", "<block>"],
        ),
    ];
    for (answered, results, sent, chat) in cases {
        for decided in [true, false] {
            let mut file = asked();
            let before = ids(&file.reader());
            let mut out = vec!["m2".to_owned()];
            if let Some((block, finished)) = &answered {
                file.answer("msg_2", block.clone(), finished.then_some("tool_use"));
                if !finished {
                    out.push("msg_2".into());
                }
            }
            if !results.is_empty() {
                file.user("r2", json!(results));
            }
            file.marker("m2");
            if decided {
                out.push(also_in_a_new_process("m2"));
            }
            let mut live = file.reader();
            assert!(live.leave_out(out.clone()));
            file.line(
                json!({"type": "assistant", "uuid": "host-row", "isSidechain": false,
                "isApiErrorMessage": false, "timestamp": "2026-12-24T11:00:00.000Z",
                "message": {"id": "host", "role": "assistant", "model": "<synthetic>",
                    "content": [text("No response requested.")]}}),
            );
            file.user("u3", json!("third"));
            live.refresh().unwrap();
            let at = sent.len() - 1;
            let before_it = at.checked_sub(1).map(|at| message_hash(&sent[at]));
            let cut = live
                .stop_cut(&message_hash(&sent[at]), before_it.as_deref())
                .unwrap();
            // What an older version sent the model goes out as it did.
            assert_eq!(cut.is_some(), decided);
            assert!(cut.is_none_or(|cut| cut.unfinished == (out.len() == 3)));
            let mut tail = sent.clone();
            tail.extend([said(text("No response requested.")), user(&[text("third")])]);
            file.request(2, &tail);
            live.refresh().unwrap();
            let mut expected = vec!["first", "one"];
            if decided {
                expected.extend(&chat);
                expected.extend(["No response requested.", "third"]);
                assert_eq!(texts(&live), expected);
                assert_eq!(ids(&live)[..before.len()], before);
            } else {
                assert!(texts(&live).iter().any(|text| text.contains(MARKER)));
            }
            file.answer("msg_3", text("three"), Some("end_turn"));
            file.user("u4", json!("fourth"));
            file.request(
                2 + tail.len(),
                &[said(text("three")), user(&[text("fourth")])],
            );
            live.refresh().unwrap();
            let out: Vec<&str> = out.iter().map(String::as_str).collect();
            assert_eq!(ids(&file.reader_leaving_out(&out)), ids(&live));
            if decided {
                expected.extend(["three", "fourth"]);
                assert_eq!(texts(&live), expected);
            }
        }
    }
}

#[test]
fn a_stop_the_runner_keeps_stays_as_claude_code_wrote_it() {
    let mut file = asked();
    file.answer("msg_2", text("half an ans"), None);
    file.marker("m2");
    let mut live = file.reader();
    live.keep_stop("m2".into());
    assert_eq!(live.undecided_stop().unwrap(), None);
    file.user("u3", json!("third"));
    let whole = user(&[text(&format!("{MARKER}\n")), text("third")]);
    let half = json!({"role": "assistant", "content": [text("half an ans")]});
    file.request(3, &[half.clone(), whole.clone()]);
    live.refresh().unwrap();
    assert_eq!(texts(&live).len(), 5);
    assert_eq!(
        live.stop_cut(&message_hash(&whole), Some(&message_hash(&half)))
            .unwrap(),
        None
    );
}

#[test]
fn the_same_words_from_a_person_stay() {
    let mut file = asked();
    file.answer("msg_2", text("two"), Some("end_turn"));
    // Typed by the person: the row says where it came from.
    file.line(json!({"type": "user", "uuid": "u3", "isSidechain": false,
        "promptSource": "user", "message": {"role": "user", "content": MARKER}}));
    let own = user(&[text(MARKER)]);
    file.request(
        3,
        &[
            json!({"role": "assistant", "content": [text("two")]}),
            own.clone(),
        ],
    );
    let mut live = file.reader();
    assert_eq!(live.undecided_stop().unwrap(), None);
    assert_eq!(live.stop_cut(&message_hash(&own), None).unwrap(), None);
    assert_eq!(texts(&live).last().unwrap(), MARKER);
}

#[test]
fn a_finished_answer_with_the_same_words_as_a_stopped_one_stays() {
    let mut file = asked();
    file.answer("msg_2", text("Yes."), None);
    file.marker("m2");
    let mut live = file.reader();
    assert!(live.leave_out(["msg_2".to_owned(), "m2".to_owned()]));
    file.user("u3", json!("third"));
    let yes = json!({"role": "assistant", "content": [text("Yes.")]});
    file.request(
        3,
        &[
            yes.clone(),
            user(&[text(&format!("{MARKER}\n")), text("third")]),
        ],
    );
    file.answer("msg_3", text("Yes."), Some("end_turn"));
    file.user("u4", json!("fourth"));
    file.request(5, &[yes, user(&[text("fourth")])]);
    live.refresh().unwrap();
    let expected = ["first", "one", "second", "third", "Yes.", "fourth"];
    assert_eq!(texts(&live), expected);
    let later = file.reader_leaving_out(&["msg_2", "m2"]);
    assert_eq!(texts(&later), expected);
    assert_eq!(ids(&later), ids(&live));
}

#[test]
fn a_decision_that_comes_after_the_request_still_holds() {
    let mut file = asked();
    file.answer("msg_2", text("half an ans"), None);
    file.marker("m2");
    file.user("u3", json!("third"));
    let half = json!({"role": "assistant", "content": [text("half an ans")]});
    let whole = user(&[text(&format!("{MARKER}\n")), text("third")]);
    file.request(3, &[half, whole]);
    let mut live = file.reader();
    assert_eq!(texts(&live).len(), 5);
    assert!(live.leave_out(["msg_2".to_owned(), "m2".to_owned()]));
    assert_eq!(texts(&live), ["first", "one", "second", "third"]);
    // Once an answer followed, the file has to be read again.
    file.answer("msg_3", text("three"), Some("end_turn"));
    let mut late = file.reader();
    assert!(!late.leave_out(["msg_2".to_owned(), "m2".to_owned()]));
}

/// On another computer, the chat still leaves out what a stop left in its session file: the
/// ids travel with it. Neither the unfinished answer nor the sentence about the stop is a
/// message there, and the gateway takes both out of the next request.
#[tokio::test]
async fn a_moved_chat_leaves_out_what_its_stop_left() {
    use crate::bridge::shim_v4::{Message, StepFacts};
    use crate::runner::host::CLAUDE_CODE;
    use crate::runner::stand_in::{fixture_for, owner, Fixture};
    use crate::runner::RunRecord;
    use crate::runner_snapshot;

    async fn started() -> (Fixture, String, String) {
        let f = fixture_for(CLAUDE_CODE);
        let mut binding = owner();
        binding.identity = subc_protocol::BindIdentity::new(CLAUDE_CODE, "s1");
        binding.set_folder("/tmp/project");
        let send = crate::runner::tests::send("second", "stopped");
        let sent = f.call(&binding, "session.send", send).await.unwrap();
        let key = binding.session_ref().unwrap();
        f.handover_finished(&key).await;
        (f, key, sent["run_id"].as_str().unwrap().to_owned())
    }

    let mut file = asked();
    file.answer("msg_2", text("half an ans"), None);
    file.marker("m2");

    let (here, key, run) = started().await;
    here.runner.request_stop_for_test(&key, &run);
    let half = json!({"role": "assistant", "content": [text("half an ans")]});
    let lineage = here.runner.session(&key).unwrap().unwrap().lineage;
    let reply = crate::runner::StoppedReply {
        lineage: &lineage,
        message: Message {
            mid: "msg_2".into(),
            live: false,
            point_read: false,
            tag_rendered: None,
            digest: crate::runner::store::transcript::digest(&half),
            edit: None,
            tags: Vec::new(),
            message: half.clone(),
        },
        facts: Some(StepFacts {
            mid: "msg_2".into(),
            ..Default::default()
        }),
        run: Some(run.clone()),
        ids: vec!["msg_2".into()],
    };
    let mark = here.runner.dispatch_mark();
    let dropped = here.runner.drop_stopped_reply(&key, reply, mark).await;
    assert!(dropped.unwrap());
    let quiet = here.runner.leave_out_stop_note(&key, "m2").await;
    assert!(quiet.unwrap());
    let snapshot = here
        .runner
        .store
        .write(&key, |tx| {
            let mut ended: RunRecord = tx.run_state(&run)?.unwrap();
            ended.state = "cancelled".into();
            ended.ended_at = Some(1);
            tx.put_run(&run, &ended)?;
            // The stand-in never says that it has the prompt, and a chat with an open send
            // isn't moved.
            tx.tx.execute(
                "UPDATE harness_runner_send SET record=json_set(record,'$.state','accepted',
                    '$.delivered',json('{\"as\":\"unknown\"}')) WHERE session_ref=?1",
                [&key],
            )?;
            Ok(runner_snapshot::snapshot(tx.tx, &key).unwrap())
        })
        .unwrap();

    let (there, same, _) = started().await;
    assert_eq!(same, key);
    there
        .runner
        .store
        .write(&key, |tx| {
            runner_snapshot::reopen(tx.tx, &snapshot).unwrap();
            Ok(())
        })
        .unwrap();
    let left_out = there.runner.excluded_host_messages(&key).unwrap();
    let mut moved = Journal::new(&file.path).leaving_out(left_out);
    moved.refresh().unwrap();
    assert_eq!(texts(&moved), ["first", "one", "second"]);
    assert_eq!(moved.undecided_stop().unwrap(), None);

    file.user("u3", json!("third"));
    let whole = user(&[text(&format!("{MARKER}\n")), text("third")]);
    moved.refresh().unwrap();
    let cut = moved
        .stop_cut(&message_hash(&whole), Some(&message_hash(&half)))
        .unwrap()
        .expect("the request holds what the stop left");
    assert!(cut.unfinished);
    assert_eq!(cut.parts.len(), 1);
    assert_eq!(cut.parts[0].blocks, [1], "the marker's block goes");
    file.request(3, &[half, whole]);
    moved.refresh().unwrap();
    assert_eq!(texts(&moved), ["first", "one", "second", "third"]);
}
