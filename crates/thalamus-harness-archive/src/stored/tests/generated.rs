//! Generated chats through a store's real files.

use cortexkit_role_compaction::part::{
    Attachment, AttachmentItem, Delivered, FileMedia, OutputFormat, RideForm, Seal,
};
use cortexkit_role_compaction::view::AppliedView;
use cortexkit_role_llm_runner::tool_result_limit::ResultCut;

use super::*;
use crate::Medium;

/// A small generator of repeatable choices (xorshift).
struct Dice(u64);

impl Dice {
    fn roll(&mut self, sides: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 % sides
    }

    fn one_in(&mut self, sides: u64) -> bool {
        self.roll(sides) == 0
    }

    fn pick<T: Clone>(&mut self, from: &[T]) -> T {
        from[self.roll(from.len() as u64) as usize].clone()
    }
}

/// A chat of a few turns.
fn chat(dice: &mut Dice) -> Vec<ClosedMessage> {
    let mut chat = Vec::new();
    let mut tag = dice.roll(3);
    while chat.len() < 5 {
        let ordinal = chat.len() as u64 + 1;
        let inline = dice.one_in(2);
        let mut message = match dice.roll(4) {
            0 | 1 => reply(dice, ordinal, inline),
            2 => row(ordinal, 0, Role::System, vec![text("0", "a rule")]),
            _ => prompt(dice, ordinal),
        };
        facts(dice, &mut message);
        number(dice, &mut message, &mut tag);
        let waiting: Vec<_> = message
            .entry
            .parts
            .iter()
            .filter_map(|part| match &part.body {
                PartBody::Tool(tool) if tool.output.is_some() && !message.results_inline => {
                    Some(tool.call_id.clone())
                }
                _ => None,
            })
            .collect();
        chat.push(message);
        if !waiting.is_empty() {
            results(dice, &mut chat, waiting, ordinal, &mut tag);
        }
    }
    chat
}

fn reply(dice: &mut Dice, ordinal: u64, inline: bool) -> ClosedMessage {
    let mut parts = Vec::new();
    let mut media = Vec::new();
    for at in 0..dice.roll(6) {
        // Pi and Claude Code name a call's part by the call, OpenCode by its position.
        let id = at.to_string();
        let call_id = format!("call-{at}");
        parts.push(match dice.roll(5) {
            0 => text(&id, dice.pick(&["", "words", "§ more words"])),
            1 => {
                let words = dice.pick(&[Some("a thought"), None]);
                let text_bytes = match words {
                    Some(words) => Some(words.len() as u64),
                    None => dice.pick(&[Some(0), None]),
                };
                let text = words.map(Into::into);
                let seal = dice.pick(&[Seal::None, Seal::Signed, Seal::Encrypted]);
                Part::new(id, PartBody::Reasoning { text, text_bytes }).with_seal(seal)
            }
            2 => call(if inline { &id } else { &call_id }, running(&call_id)),
            _ => {
                let mut statuses = vec![ToolStatus::Completed, ToolStatus::Error];
                statuses.push(ToolStatus::Denied);
                let output = dice.pick(&["", "found", r#"{"a":1}"#, r#"{ "a": 1.0 }"#]);
                let format = dice.pick(&[OutputFormat::Text, OutputFormat::Json]);
                let mut tool = answered(&call_id, dice.pick(&statuses), output)
                    .with_output_format(format)
                    .with_provider_executed(dice.one_in(5));
                let id = if inline { id } else { call_id };
                if dice.one_in(4) {
                    let mime = dice.pick(&["image/svg+xml", "application/pdf"]);
                    let file = FileMedia::inline(mime, None);
                    let item = AttachmentItem::File(file);
                    tool.set_attachments(vec![Attachment::new("7", item)]);
                    media.push(medium(&id, Some("7"), mime));
                }
                call(&id, tool)
            }
        });
    }
    let mut message = row(ordinal, 0, Role::Assistant, parts);
    message.media = media;
    message.results_inline = inline;
    for part in &message.entry.parts {
        let answered = matches!(&part.body, PartBody::Tool(tool) if tool.output.is_some());
        if answered && dice.one_in(5) {
            let cut = ResultCut::new(7, ordinal as usize * 100);
            message.result_forms.push(super::cut_form(&part.id, cut));
        }
    }
    if dice.one_in(3) {
        message.entry.generated_under = Some(AppliedView::new(2, "b".repeat(64)));
    }
    message
}

fn prompt(dice: &mut Dice, ordinal: u64) -> ClosedMessage {
    let mut parts = vec![text("text", dice.pick(&["please", "", "go on"]))];
    let mut media = Vec::new();
    for at in 0..dice.roll(3) {
        let id = format!("file:{at}");
        let mime = dice.pick(&["application/pdf", "image/svg+xml", "text/csv"]);
        let mut file = FileMedia::inline(mime, None);
        file.name = dice.pick(&[None, Some("report".into()), Some("ü".repeat(200))]);
        media.push(medium(&id, None, mime));
        parts.push(Part::new(id, PartBody::File(file)));
    }
    let mut message = row(ordinal, 0, Role::User, parts);
    message.media = media;
    message
}

fn medium(part: &str, attachment: Option<&str>, mime: &str) -> Medium {
    Medium {
        part: part.into(),
        attachment: attachment.map(str::to_owned),
        mime: mime.into(),
        bytes: mime.as_bytes().to_vec().into(),
    }
}

/// What the harness recorded beside the message.
fn facts(dice: &mut Dice, message: &mut NeutralMessage) {
    if dice.one_in(8) {
        message.listed = false;
        return;
    }
    let ordinal = message.entry.ordinal;
    let mut maybe = |name: &str, value: Value| {
        if dice.one_in(3) {
            message.facts.insert(name.into(), value);
        }
    };
    maybe("created_at", json!(ordinal));
    maybe("completed_at", json!(ordinal + 1));
    maybe("sender", json!("example-module"));
    maybe("send_id", json!("send"));
    maybe("client_message_id", json!("client"));
    maybe("reply_method", json!("say"));
    maybe("delivered_as", json!({"mode": "steer"}));
    maybe(
        "run",
        json!({"run_id": "run", "episode": "1", "final": ordinal.is_multiple_of(2)}),
    );
    maybe("runner_entry", json!({"code": "host_stored_no_reply"}));
    if message.entry.role == Role::Assistant {
        maybe(
            "model_fallback",
            json!({"requested": "one", "answered": "two"}),
        );
    }
    let mut calls = Vec::new();
    let mut times = Vec::new();
    for part in &message.entry.parts {
        let PartBody::Tool(tool) = &part.body else {
            continue;
        };
        let id = &tool.call_id;
        let mut call = item(id, json!({}));
        let mut time = item(id, json!({}));
        if !dice.one_in(4) {
            call["call_key"] = json!(format!("m{ordinal}/{id}"));
        }
        if dice.one_in(3) {
            call["call_carrier"] = json!("elsewhere");
        }
        if dice.one_in(3) {
            call["dispatched_to"] = json!("example-tools");
        }
        for name in ["started_at", "finished_at", "schema_pin", "name"] {
            if dice.one_in(3) {
                time[name] = match name {
                    "schema_pin" => json!("tp1.pin"),
                    "name" => json!("search"),
                    _ => json!(ordinal * 10),
                };
            }
        }
        let words = ["denied", "not_executed", "cancelled"];
        if dice.one_in(3) {
            time["unanswered"] = json!(dice.pick(&words));
            if dice.one_in(2) {
                time["reason"] = json!("arguments_incomplete");
            }
        } else if tool.output.is_none() && dice.one_in(3) {
            call["indeterminate"] = json!(true);
        }
        calls.push(call);
        if !dice.one_in(5) {
            times.push(time);
        }
    }
    if dice.one_in(2) {
        times.reverse();
    }
    if !calls.is_empty() {
        set(message, json!({"tool_calls": calls, "tool_times": times}));
    }
}

/// Give the parts their numbers, as a harness does, or leave them out where it can't know them.
fn number(dice: &mut Dice, message: &mut NeutralMessage, tag: &mut u64) {
    *tag += dice.pick(&[0, 0, 3]);
    message.tag_base = Some(*tag);
    let entry = &mut message.entry;
    entry.numbers_unknown = dice.one_in(10);
    for part in &mut entry.parts {
        part.omitted = dice.one_in(10) || !message.listed;
        let numbered = match &part.body {
            PartBody::Text { .. } => entry.role != Role::System,
            PartBody::Tool(tool) => !tool.provider_executed,
            _ => false,
        };
        if numbered && !part.omitted && !entry.numbers_unknown {
            *tag += dice.pick(&[1, 1, 1, 2]);
            part.tag = Some(*tag);
        }
    }
    let numbers = message.entry.parts.iter().filter_map(|part| part.tag);
    *tag = numbers.max().unwrap_or(0).max(*tag);
}

/// The messages that carry the results of reply `caller`'s calls, with a person's words in some,
/// and notices that rode on them.
fn results(
    dice: &mut Dice,
    chat: &mut Vec<ClosedMessage>,
    mut waiting: Vec<String>,
    caller: u64,
    tag: &mut u64,
) {
    if dice.one_in(2) {
        waiting.reverse();
    }
    while !waiting.is_empty() {
        let ordinal = chat.len() as u64 + 1;
        let taken = 1 + dice.roll(waiting.len() as u64) as usize;
        let words = dice.one_in(3);
        let parts = Vec::from_iter(words.then(|| text("0", "and this")));
        let mut message = row(ordinal, 0, Role::User, parts);
        let mut notices = Vec::new();
        for (at, call_id) in waiting.drain(..taken).enumerate() {
            let index = at + usize::from(words);
            message.results.push(place(caller, &call_id, index));
            let reply = &mut chat[caller as usize - 1];
            let calls = reply.facts.get("tool_calls").and_then(Value::as_array);
            let made = |call: &&Value| call["tool_call_id"] == json!(call_id);
            let call = calls.and_then(|calls| calls.iter().find(made)).cloned();
            let Some(key) = call.as_ref().and_then(|call| call.get("call_key")) else {
                continue;
            };
            if !dice.one_in(3) {
                continue;
            }
            let mut notice = json!({"part": index, "call_key": key, "send_id": "s",
                "sender": "example-module", "text": "a reminder",
                "delivered_as": dice.pick(&["tool_result", "turn_system"])});
            if let Some(carrier) = call.as_ref().and_then(|call| call.get("call_carrier")) {
                notice["call_carrier"] = carrier.clone();
            }
            notices.push(notice);
            for part in &mut reply.entry.parts {
                if let PartBody::Tool(tool) = &mut part.body {
                    if tool.call_id == call_id {
                        let ride = Delivered::new("example-module", "a reminder");
                        tool.set_delivered(vec![ride.with_forms(vec![RideForm::ToolResult])]);
                    }
                }
            }
        }
        if !notices.is_empty() {
            set(&mut message, json!({"notices": notices}));
        }
        number(dice, &mut message, tag);
        chat.push(message);
    }
}

/// The storage library has rules of its own about an archive. A chat without anything odd meets
/// all of them, and comes back from real files as it does from memory.
#[tokio::test]
async fn a_generated_chat_comes_back_from_real_files() {
    let folder = tempfile::tempdir().unwrap();
    let data = folder.path().join(crate::HARNESSES);
    let files = crate::part_folders(&data, crate::HARNESSES).remove(0);
    let store = crate::Store::open(files, crate::DeploymentKey::new(1, &[5; 32]));
    let written = crate::written_formats();
    let mut dice = Dice(0x2212_2026);
    let (mut same, mut cut, mut keyless) = (0, 0, 0);
    for round in 0..150 {
        let chat = chat(&mut dice);
        // The writer keeps ids apart from Model Runner's own; `m<n>-x` is none of those.
        let name = crate::PartName {
            project_root: "generated".into(),
            harness: "pretend-host".into(),
            session: format!("chat-{round}"),
        };
        let mut writer = store.create_part(name, 1, 0).await.unwrap();
        let ids = chat.iter().map(|message| message.entry.mid.clone());
        writer.begin_step(ids.collect()).unwrap();
        match writer.append_page(chat.clone()).await {
            Ok(()) => same += 1,
            // No harness attaches a file to a refusal, and the stored form has no place for it.
            Err(error) if error.to_string().contains("a denied result with files") => continue,
            Err(error) => panic!("round {round}: {error}"),
        }
        let part = writer.seal(1).await.unwrap();
        drop(writer);
        let names = crate::part_formats(&data, store.keys(), &part);
        for name in names.await.unwrap() {
            assert!(written.contains(&name), "round {round}: {name}");
        }
        let expected: Vec<_> = chat.into_iter().map(|m| normalize(m).unwrap()).collect();
        let last = expected.last().unwrap();
        let tags = expected.iter().flat_map(|m| m.entry.parts.iter());
        let highest = tags.filter_map(|part| part.tag).max().unwrap_or(0);
        assert_eq!(part.through.mid, last.entry.mid);
        assert_eq!(
            part.through.tag_checkpoint,
            highest.max(last.tag_base.unwrap())
        );
        cut += expected.iter().map(|m| m.result_forms.len()).sum::<usize>();
        let calls = expected.iter().filter_map(|m| m.facts.get("tool_calls"));
        let calls = calls.flat_map(|calls| calls.as_array().unwrap());
        let named =
            |call: &&Value| call.get("call_key").is_none() && call.get("call_carrier").is_some();
        keyless += calls.filter(named).count();
        let reader = store.open_reader(&part).await.unwrap();
        assert_eq!(
            reader.page(1, 100).await.unwrap(),
            expected,
            "round {round}"
        );
        for message in &expected {
            for part in &message.entry.parts {
                let Some(tag) = part.tag else { continue };
                let crate::Numbered::Row(row) = reader.row_by_tag(tag).await.unwrap() else {
                    panic!("round {round}: number {tag} isn't found");
                };
                assert_eq!(row.closed.entry, message.entry, "round {round}, {tag}");
            }
        }
    }
    assert!(same > 100, "only {same} chats were written");
    assert!(cut > 10, "only {cut} results were cut");
    assert!(keyless > 10, "only {keyless} calls had a runner and no key");
}
