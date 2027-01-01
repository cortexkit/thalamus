use super::*;
use crate::runner::closed::tests::{Chat, PNG};
use crate::runner::compaction::rig::{mid, pi_row};
use crate::runner::host::{ANTIGRAVITY, CLAUDE_CODE, OPENCODE2, PI};
use crate::runner::store::moved_messages::{Beside, MovedMessage};
use base64::{engine::general_purpose::STANDARD, Engine as _};
use cortexkit_role_llm_runner::content_digest::sha256_hex;
use cortexkit_role_llm_runner::harness_move::{DecodedEntry, OriginalSlot, Part};
use cortexkit_role_llm_runner::tool_result_limit::ResultCut;
use std::sync::atomic::Ordering;

mod signed;

const HARNESSES: [&str; 4] = [OPENCODE2, PI, CLAUDE_CODE, ANTIGRAVITY];
const TEXT: &str = "A made-up answer";

/// One chat per harness with everything a package has to carry: plain text, photos, results
/// stored later and in another order, a call id used twice, a call without a result, signed
/// and redacted reasoning, a host-written text and a message without parts.
fn sample(harness: &str) -> Vec<Value> {
    match harness {
        OPENCODE2 => opencode_rows(),
        PI => pi_rows(),
        CLAUDE_CODE => claude_rows(),
        _ => antigravity_rows(),
    }
}

/// The last message of the sample's first tool group: a place where its border can be.
fn first_group(harness: &str) -> u64 {
    match harness {
        OPENCODE2 => 2,
        CLAUDE_CODE => 3,
        _ => 4,
    }
}

fn opencode_rows() -> Vec<Value> {
    let photo = json!({"type":"image","mime":"image/png","data":PNG});
    let reply = |at: usize, provider: &str, model: &str, content: Value| {
        json!({"id":mid(at),"type":"assistant","time":{"created":1000+at,"completed":1001+at},
            "model":{"providerID":provider,"id":model},"content":content})
    };
    let done = |id: &str, content: Value| {
        json!({"type":"tool","id":id,"name":"echo",
            "state":{"status":"completed","input":{"text":id},"content":content}})
    };
    let mut signed_call = done(
        "again",
        json!([{"type":"text","text":"with a photo"}, photo]),
    );
    signed_call["native"] = json!({"thoughtSignature":"Z2VtaW5p"});
    let summary = |text: &str, encrypted: Value| {
        json!({"type":"reasoning","text":text,
            "native":{"itemId":"rs_1","reasoningEncryptedContent":encrypted}})
    };
    vec![
        json!({"id":mid(0),"type":"user","time":{"created":1000},"text":"A made-up question",
            "files":[{"mime":"image/png","data":PNG,"name":"sample.png","source":{"type":"inline"}}]}),
        reply(
            1,
            "anthropic",
            "claude-opus-5",
            json!([
                {"type":"reasoning","text":"Weighing it","native":{"signature":"c2lnbmVk"}},
                {"type":"reasoning","text":"","native":{"redactedData":"aGlkZGVu"}},
                {"type":"reasoning","text":"\u{2060}","native":{"signature":"cortexkit-note:1"}},
                {"type":"text","text":TEXT},
                done("again", json!([{"type":"text","text":"first"}])),
            ]),
        ),
        reply(
            2,
            "google-platform",
            "gemini-3-pro",
            json!([
                signed_call,
                {"type":"tool","id":"failed","name":"echo","state":{"status":"error",
                    "input":{},"error":{"message":"it failed"}}},
            ]),
        ),
        json!({"id":mid(3),"type":"synthetic","time":{"created":1003},"text":"Continue."}),
        reply(4, "anthropic", "claude-opus-5", json!([])),
        json!({"id":mid(5),"type":"user","time":{"created":1005},"text":"And now?"}),
        reply(
            6,
            "openai",
            "gpt-6",
            json!([
                summary("First", Value::Null),
                summary("Second", json!("half")),
                summary("Third", json!("whole")),
                {"type":"tool","id":"open","name":"echo",
                    "state":{"status":"running","input":{"text":"open"},"content":[]}},
            ]),
        ),
    ]
}

fn pi_rows() -> Vec<Value> {
    let row = |at: usize, message: Value| pi_row(at, 1000 + at as u64, message);
    let photo = json!({"type":"image","data":PNG,"mimeType":"image/png"});
    let call = |id: &str| json!({"type":"toolCall","id":id,"name":"echo","arguments":{"text":id}});
    let result = |id: &str, content: Value, error: bool| {
        json!({"role":"toolResult","toolCallId":id,"toolName":"echo","content":content,
            "isError":error,"timestamp":1})
    };
    let reply = |provider: &str, api: &str, model: &str, content: Value| {
        json!({"role":"assistant","stopReason":"toolUse","timestamp":1,"provider":provider,
            "api":api,"model":model,"content":content})
    };
    let item = json!({"type":"reasoning","id":"rs_1","encrypted_content":"whole",
        "summary":[{"type":"summary_text","text":"First"}],"status":"completed"});
    let mut signed_call = call("again");
    signed_call["thoughtSignature"] = json!("Z2VtaW5p");
    vec![
        row(
            0,
            json!({"role":"user","timestamp":1,
                "content":[{"type":"text","text":"A made-up question"}, photo]}),
        ),
        row(
            1,
            reply(
                "anthropic",
                "anthropic-messages",
                "claude-opus-5",
                json!([
                    {"type":"thinking","thinking":"Weighing it","thinkingSignature":"c2lnbmVk"},
                    {"type":"thinking","thinking":"[Reasoning redacted]","redacted":true,
                        "thinkingSignature":"aGlkZGVu"},
                    {"type":"thinking","thinking":"\u{2060}","thinkingSignature":"cortexkit-note:1"},
                    {"type":"text","text":TEXT}, call("again"), call("other"),
                ]),
            ),
        ),
        row(
            2,
            result(
                "other",
                json!([{"type":"text","text":"with a photo"}, photo]),
                false,
            ),
        ),
        row(
            3,
            result("again", json!([{"type":"text","text":"first"}]), false),
        ),
        row(
            4,
            reply(
                "google-platform",
                "google-generative-ai",
                "gemini-3-pro",
                json!([signed_call]),
            ),
        ),
        row(
            5,
            result("again", json!([{"type":"text","text":"it failed"}]), true),
        ),
        row(6, json!({"role":"user","timestamp":1,"content":[]})),
        row(
            7,
            json!({"role":"user","timestamp":1,"content":[{"type":"text","text":"And now?"}]}),
        ),
        row(
            8,
            reply(
                "openai-codex",
                "openai-codex-responses",
                "gpt-6",
                json!([
                    {"type":"thinking","thinking":"First","thinkingSignature":item.to_string()},
                    call("open"),
                ]),
            ),
        ),
    ]
}

fn claude_rows() -> Vec<Value> {
    let photo = json!({"type":"image",
        "source":{"type":"base64","data":PNG,"media_type":"image/png"}});
    let row = |at: usize, role: &str, content: Value| {
        let mut row = json!({"id":mid(at),"type":"message","role":role,
            "time":{"created":1000+at},"message":{"role":role,"content":content}});
        if role == "assistant" {
            row["model"] = json!("claude-opus-5");
        }
        row
    };
    let call = |id: &str| json!({"type":"tool_use","id":id,"name":"mcp__thalamus__echo","input":{"text":id}});
    let result =
        |id: &str, content: Value| json!({"type":"tool_result","tool_use_id":id,"content":content});
    let mut failed = result("again", json!("it failed"));
    failed["is_error"] = json!(true);
    vec![
        row(
            0,
            "user",
            json!([{"type":"text","text":"A made-up question"}, photo]),
        ),
        row(
            1,
            "assistant",
            json!([
                {"type":"thinking","thinking":"Weighing it","signature":"c2lnbmVk"},
                {"type":"redacted_thinking","data":"aGlkZGVu"},
                {"type":"thinking","thinking":"\u{2060}","signature":"cortexkit-note:1"},
                {"type":"text","text":TEXT}, call("again"), call("other"),
            ]),
        ),
        // The empty text is no part, so the results' places skip it.
        row(
            2,
            "user",
            json!([
                {"type":"text","text":""},
                result("other", json!([{"type":"text","text":"with a photo"}, photo])),
                {"type":"text","text":"A steer beside the results"},
                result("again", json!([{"type":"text","text":"first"}])),
            ]),
        ),
        row(3, "assistant", json!([call("again")])),
        row(4, "user", json!([failed])),
        row(5, "system", json!("")),
        row(6, "user", json!("And now?")),
        row(7, "assistant", json!([call("open")])),
    ]
}

fn antigravity_rows() -> Vec<Value> {
    let step = |at: usize, role: &str, kind: &str, parts: Value| {
        json!({"id":format!("step-{at}"),"role":role,"kind":kind,"status":3,
            "stepDigest":format!("sample-{at}"),"createdAt":1000+at,"parts":parts})
    };
    let call = |id: &str| {
        json!({"functionCall":{"id":id,"name":"mcp_thalamus_echo","args":{"text":id}},
            "thoughtSignature":"Z2VtaW5p"})
    };
    let result = |id: &str, response: Value| json!([{"functionResponse":{"id":id,"name":"mcp_thalamus_echo","response":response}}]);
    let mut untimed = step(6, "system", "other", json!([]));
    untimed["createdAt"] = Value::Null;
    vec![
        step(
            0,
            "user",
            "prompt",
            json!([{"text":"A made-up question"},{"inlineData":{"mimeType":"image/png","data":PNG}}]),
        ),
        step(
            1,
            "model",
            "model",
            json!([{"text":"Weighing it","thought":true,"thoughtSignature":"Z2VtaW5p"},
                {"text":TEXT}, call("again"), call("other")]),
        ),
        step(
            2,
            "user",
            "tool",
            result("other", json!({"output":"second"})),
        ),
        step(
            3,
            "user",
            "tool",
            result("again", json!({"output":"first"})),
        ),
        step(4, "model", "model", json!([call("again")])),
        step(
            5,
            "user",
            "tool",
            result("again", json!({"error":"it failed"})),
        ),
        untimed,
        step(7, "user", "prompt", json!([{"text":"And now?"}])),
        step(8, "model", "model", json!([call("open")])),
    ]
}

/// The results stored in later messages, as `(call, call id, message, place)`.
fn places(harness: &str) -> Vec<(u64, &'static str, u64, u64)> {
    match harness {
        OPENCODE2 => vec![],
        CLAUDE_CODE => vec![(2, "again", 3, 2), (2, "other", 3, 0), (4, "again", 5, 0)],
        _ => vec![(2, "again", 4, 0), (2, "other", 3, 0), (5, "again", 6, 0)],
    }
}

/// The signatures the sample's package has, as `(message, part, provider, model, payload)`.
fn signatures(harness: &str) -> Vec<(u64, &'static str, &'static str, &'static str, String)> {
    const CLAUDE: (&str, &str) = ("anthropic", "claude-opus-5");
    const GEMINI: (&str, &str) = ("google", "gemini-3-pro");
    let sig = |at, part, (provider, model), data: &str| (at, part, provider, model, data.into());
    let mut all = vec![
        sig(2, "0", CLAUDE, "c2lnbmVk"),
        sig(2, "1", CLAUDE, "aGlkZGVu"),
    ];
    match harness {
        CLAUDE_CODE => {}
        ANTIGRAVITY => all.clear(),
        OPENCODE2 => {
            all.push(sig(3, "0", GEMINI, "Z2VtaW5p"));
            let item = json!({"type":"reasoning","id":"rs_1","encrypted_content":"whole",
                "summary":[{"type":"summary_text","text":"First"},
                    {"type":"summary_text","text":"Second"},{"type":"summary_text","text":"Third"}]});
            all.push(sig(7, "0", ("openai", "gpt-6"), &item.to_string()));
        }
        _ => {
            all.push(sig(5, "again", GEMINI, "Z2VtaW5p"));
            let item = pi_rows()[8]["message"]["content"][0]["thinkingSignature"].clone();
            all.push(sig(9, "0", ("openai", "gpt-6"), item.as_str().unwrap()));
        }
    }
    all
}

struct Folder {
    root: tempfile::TempDir,
}

impl Folder {
    fn new() -> Self {
        Self {
            root: crate::tests::module_data_dir(),
        }
    }

    fn path(&self) -> PathBuf {
        self.root.path().join("harness-moves/sample")
    }

    /// Every file and folder of the package, by relative path.
    fn files(&self) -> Vec<String> {
        fn walk(dir: &Path, root: &Path, found: &mut Vec<String>) {
            for child in std::fs::read_dir(dir).into_iter().flatten() {
                let path = child.unwrap().path();
                let name = path.strip_prefix(root).unwrap().to_string_lossy();
                found.push(name.replace(std::path::MAIN_SEPARATOR, "/"));
                if path.is_dir() {
                    walk(&path, root, found);
                }
            }
        }
        let mut found = Vec::new();
        walk(&self.path(), &self.path(), &mut found);
        found.sort();
        found
    }
}

fn facts(after: Option<&Border>, ordinal: u64, mid: &str) -> HeaderFacts {
    let sealed = after.map(|border| {
        serde_json::from_value(json!({"parts":[{
            "store":"thalamus-harness","locator":"sample-part","incarnation":"sample-1",
            "position":"7","first":1,"tag_before":0,
            "through":{"ordinal":border.ordinal,"mid":border.mid,"tag_checkpoint":border.tag_checkpoint},
        }]}))
        .unwrap()
    });
    HeaderFacts {
        runner_module: "thalamus-harness".into(),
        model: Model::new("anthropic".into(), "claude-opus-5".into()),
        through: Through::new(mid.into(), ordinal),
        sealed,
        list: None,
        summary: None,
        created_at_ms: 1_700_000_000_000,
    }
}

/// [`super::write`]. Which names Claude Code gives the plan's tools is known only to the
/// harness module, so its chats are written here with its prefix taken off by hand.
async fn write(
    runner: &Runner,
    reference: &str,
    after: Option<&Border>,
    facts: HeaderFacts,
    folder: &Path,
) -> Result<Written, Refusal> {
    if runner.session(reference)?.unwrap().harness != CLAUDE_CODE {
        return super::write(runner, reference, after, facts, folder).await;
    }
    let history = runner.closed_history(reference).await?;
    let plan_name: PlanName =
        Arc::new(|name| name.strip_prefix("mcp__thalamus__").unwrap_or(name).into());
    write_from(runner, reference, &history, after, facts, plan_name, folder).await
}

/// What a page call gives, joined as a reader joins it.
fn joined(mut read: impl FnMut(u64) -> Result<Page, Refusal>) -> Vec<u8> {
    let mut all = Vec::new();
    let mut offset = Some(0);
    while let Some(at) = offset {
        let page = read(at).unwrap();
        assert_eq!(page.offset, at);
        assert_eq!(page.sha256, sha256_hex(&page.data));
        all.extend(page.data);
        offset = page.next_offset;
    }
    all
}

fn decode(package: &[u8]) -> (Header, Vec<DecodedEntry>) {
    let mut decoder = Decoder::new(package).unwrap();
    let header = decoder.header().clone();
    let mut entries = Vec::new();
    while let Some(entry) = decoder.next_entry().unwrap() {
        entries.push(entry);
    }
    decoder.finish().unwrap();
    (header, entries)
}

fn tools(
    entry: &Entry,
) -> impl Iterator<Item = &cortexkit_role_llm_runner::harness_move::ToolPart> {
    entry.parts.iter().filter_map(|part| match part {
        Part::Tool(tool) => Some(&**tool),
        _ => None,
    })
}

/// The sample's last call is still running, and so is the run that its replies name.
fn keep_running(chat: &Chat) {
    let session = chat.runner.session(&chat.reference).unwrap().unwrap();
    let run: crate::runner::RunRecord = serde_json::from_value(json!({
        "run_id": "fixture-run", "lineage": session.lineage, "send_id": "fixture-send",
        "state": "active", "started_at": 1000,
    }))
    .unwrap();
    let write = |tx: &mut crate::runner::store::Tx<'_>| tx.put_run("fixture-run", &run);
    chat.runner.store.write(&chat.reference, write).unwrap();
}

/// Write the chat after `after` and compare the package with the harness's rows and with what
/// `session.entries` serves. `before` is the number of messages the index doesn't hold.
async fn check(harness: &'static str, chat: &Chat, after: Option<&Border>, before: u64) {
    let rows = sample(harness);
    keep_running(chat);
    let folder = Folder::new();
    let last = rows.len() as u64;
    let last_mid = rows.last().unwrap()["id"].as_str().unwrap();
    let written = write(
        &chat.runner,
        &chat.reference,
        after,
        facts(after, before + last, last_mid),
        &folder.path(),
    )
    .await
    .unwrap_or_else(|error| panic!("{harness}: {error:?}"));
    let package = joined(|at| page(&folder.path(), at, 1000));
    assert_eq!(written.bytes, package.len() as u64);
    assert_eq!(written.sha256, sha256_hex(&package));
    let (header, entries) = decode(&package);
    assert_eq!(header.package_id, written.package_id);
    assert_eq!(header.source.harness, harness);
    assert_eq!(header.source.session_ref, chat.reference);
    assert_eq!(
        (header.entries, &header.media),
        (written.entries, &written.media)
    );
    assert_eq!(header.sealed, facts(after, 1, "").sealed);

    let from = after.map_or(0, |border| border.ordinal - before);
    let numbers: Vec<_> = entries
        .iter()
        .map(|found| {
            (
                found.entry.source_entry - before,
                found.entry.source_mid.as_str(),
            )
        })
        .collect();
    let expected: Vec<_> = rows
        .iter()
        .zip(1..)
        .skip(from as usize)
        .map(|(row, at)| (at, row["id"].as_str().unwrap()))
        .collect();
    assert_eq!(numbers, expected, "{harness}");
    assert_eq!(written.entries, last - from);

    let neutral = chat.entries().await;
    let mut signed = Vec::new();
    let mut slots = Vec::new();
    let mut host_written = Vec::new();
    for (found, source) in entries.iter().zip(neutral.iter().skip(from as usize)) {
        let entry = &found.entry;
        let at = entry.source_entry - before;
        let row = &rows[at as usize - 1];
        assert_eq!(entry.source_entry, source.ordinal);
        assert_eq!(
            serde_json::to_value(entry.role).unwrap(),
            serde_json::to_value(&source.role).unwrap()
        );
        let stored = match harness {
            PI => Some(source.written_at as i64),
            ANTIGRAVITY => row["createdAt"].as_i64(),
            _ => row["time"]["created"].as_i64(),
        };
        assert_eq!(entry.at_ms, stored, "{harness} {at}");
        let reply = source.role == cortexkit_role_compaction::read::Role::Assistant;
        assert_eq!(entry.run.as_deref(), reply.then_some("fixture-run"));
        // The original layout: the message's own parts and the results it stores.
        let own = found
            .slots
            .iter()
            .filter(|slot| matches!(slot, OriginalSlot::Part(_)))
            .count();
        assert_eq!(own, entry.parts.len());
        assert_eq!(entry.parts.len(), source.parts.len(), "{harness} {at}");
        for (part, source) in entry.parts.iter().zip(&source.parts) {
            let part = serde_json::to_value(part).unwrap();
            let mut source = serde_json::to_value(source).unwrap();
            if (harness, at, &source["id"]) == (ANTIGRAVITY, 2, &json!("again")) {
                // `session.entries` joins Antigravity's results by the call id alone, so a
                // call whose id is used again shows the later call's result there.
                source["status"] = json!("completed");
                source["output"] = json!("first");
                source["output_bytes"] = json!(5);
            }
            for left_out in ["digest", "tokens", "tag", "transport", "size"] {
                assert!(part.get(left_out).is_none(), "{harness} {at} {left_out}");
            }
            let redacted = matches!(harness, PI | OPENCODE2) && at == 2 && part["id"] == "1";
            for (name, value) in source.as_object().unwrap() {
                match name.as_str() {
                    "digest" | "tokens" | "tag" | "transport" | "attachments" => {}
                    "size" => assert_eq!(&part["bytes"], value),
                    "name" if part["kind"] == "tool" => assert_eq!(part[name], "echo"),
                    "text" | "text_bytes" if redacted => assert_eq!(part.get(name), None),
                    _ => assert_eq!(part.get(name), Some(value), "{harness} {at} {name}"),
                }
            }
            if let Some(signature) = part.get("signature") {
                let text = |name: &str| signature[name].as_str().unwrap().to_owned();
                let data = String::from_utf8(STANDARD.decode(text("data")).unwrap()).unwrap();
                let id = part["id"].as_str().unwrap().to_owned();
                signed.push((at, id, text("provider"), text("model"), data));
            }
            if part["host_written"] == true {
                host_written.push((at, part["id"].as_str().unwrap().to_owned()));
            }
            let attached = part["attachments"].as_array().map_or(0, Vec::len);
            let expected = source["attachments"].as_array().map_or(0, Vec::len);
            assert_eq!(attached, expected, "{harness} {at}");
        }
        for tool in tools(entry) {
            if let Some(slot) = tool.result_slot().unwrap() {
                slots.push((
                    at,
                    tool.call_id.clone(),
                    slot.source_entry - before,
                    slot.index,
                ));
            }
        }
    }
    let kept = |at: u64| at > from;
    let expected: Vec<_> = signatures(harness)
        .into_iter()
        .filter(|(at, ..)| kept(*at))
        .map(|(at, part, provider, model, data)| {
            (
                at,
                part.to_owned(),
                provider.to_owned(),
                model.to_owned(),
                data,
            )
        })
        .collect();
    for (found, wanted) in signed.iter().zip(&expected) {
        assert_eq!(
            (&found.0, &found.1, &found.2, &found.3),
            (&wanted.0, &wanted.1, &wanted.2, &wanted.3),
            "{harness}"
        );
        let same = match serde_json::from_str::<Value>(&wanted.4) {
            Ok(item) => serde_json::from_str::<Value>(&found.4).unwrap() == item,
            Err(_) => found.4 == wanted.4,
        };
        assert!(same, "{harness}: {} is not {}", found.4, wanted.4);
    }
    assert_eq!(signed.len(), expected.len(), "{harness}: {signed:?}");
    let expected: Vec<_> = places(harness)
        .into_iter()
        .filter(|(call, ..)| kept(*call))
        .map(|(call, id, at, index)| (call, id.to_owned(), at, index))
        .collect();
    assert_eq!(slots, expected, "{harness}");
    let expected: Vec<_> = match harness {
        OPENCODE2 => vec![(4, "text")],
        CLAUDE_CODE => vec![(1, "0")],
        _ => vec![],
    };
    let expected: Vec<_> = expected
        .into_iter()
        .filter(|(at, _)| kept(*at))
        .map(|(at, part)| (at, part.to_owned()))
        .collect();
    assert_eq!(host_written, expected, "{harness}");

    let open = tools(&entries.last().unwrap().entry).last().unwrap();
    assert_eq!(
        (open.status, &open.output, open.result_slot().unwrap()),
        (
            cortexkit_role_llm_runner::harness_move::ToolStatus::Running,
            &None,
            None
        )
    );

    // All photos of a sample are the same bytes, so the package stores them once.
    let bytes = STANDARD.decode(PNG).unwrap();
    let digest = sha256_hex(&bytes);
    let photo = from == 0 || harness == OPENCODE2;
    assert_eq!(
        (written.media.count, written.media.bytes),
        if photo {
            (1, bytes.len() as u64)
        } else {
            (0, 0)
        },
        "{harness}"
    );
    let mut files = vec!["media.jsonl".to_owned(), "package.jsonl".into()];
    if photo {
        files.extend(["media".into(), format!("media/{digest}")]);
        let stored = joined(|at| media_page(&folder.path(), &digest, at, 20));
        assert_eq!(stored, bytes, "{harness}");
    }
    files.sort();
    assert_eq!(folder.files(), files, "{harness}");
    if after.is_none() {
        signed::record(harness, &rows, &package, &folder.path());
    }
}

/// The border at the end of the sample's first tool group.
async fn border(harness: &str, chat: &Chat) -> Border {
    let entries = chat.entries().await;
    let through = &entries[first_group(harness) as usize - 1];
    let tags = entries[..first_group(harness) as usize]
        .iter()
        .flat_map(|entry| &entry.parts)
        .filter_map(|part| part.tag);
    Border::new(through.ordinal, &through.mid, tags.max().unwrap())
}

#[tokio::test]
async fn every_harness_writes_what_its_messages_hold_with_and_without_a_border() {
    for harness in HARNESSES {
        let chat = Chat::new(harness, sample(harness)).await;
        check(harness, &chat, None, 0).await;
        let after = border(harness, &chat).await;
        check(harness, &chat, Some(&after), 0).await;
    }
}

#[tokio::test]
async fn a_chat_that_moved_before_is_written_from_its_own_border_on() {
    for harness in HARNESSES {
        let own = Border::new(900, "closed-900", 1200);
        let chat = Chat::after(harness, sample(harness), Some(own.clone())).await;
        check(harness, &chat, Some(&own), 900).await;

        let folder = Folder::new();
        let last = sample(harness).last().unwrap()["id"].clone();
        let through = 900 + sample(harness).len() as u64;
        let facts = |after| facts(after, through, last.as_str().unwrap());
        let refused = async |after: Option<&Border>, facts: HeaderFacts| {
            write(&chat.runner, &chat.reference, after, facts, &folder.path())
                .await
                .unwrap_err()
        };
        // Without its border the package would look like the whole chat.
        assert_eq!(
            refused(None, facts(None)).await.code,
            "sealed_history_required"
        );
        let another = Border::new(own.ordinal, "closed-899", own.tag_checkpoint);
        for (after, facts) in [
            (&another, facts(Some(&another))),
            (&own, facts(Some(&another))),
            (&own, facts(None)),
        ] {
            let error = refused(Some(after), facts).await;
            assert_eq!(error.code, "harness_move_package_invalid");
            assert_eq!(error.detail.unwrap()["reason"], "sealed_mismatch");
        }
        assert_eq!(folder.files(), Vec::<String>::new());
    }
}

#[tokio::test]
async fn only_the_newest_message_ends_a_package_and_none_after_the_border_is_fine() {
    let rows = sample(OPENCODE2);
    let chat = Chat::new(OPENCODE2, rows.clone()).await;
    let folder = Folder::new();
    for (ordinal, name) in [(6, mid(5)), (7, mid(5)), (6, mid(6))] {
        let facts = facts(None, ordinal, &name);
        let error = write(&chat.runner, &chat.reference, None, facts, &folder.path())
            .await
            .unwrap_err();
        assert_eq!(error.code, "harness_move_source_advanced");
        assert_eq!(error.detail.unwrap(), json!({"newest_mid": mid(6)}));
    }
    let tags = chat.entries().await;
    let tag = tags
        .iter()
        .flat_map(|entry| &entry.parts)
        .filter_map(|part| part.tag)
        .max();
    let after = Border::new(7, mid(6), tag.unwrap());
    let written = write(
        &chat.runner,
        &chat.reference,
        Some(&after),
        facts(Some(&after), 7, &mid(6)),
        &folder.path(),
    )
    .await
    .unwrap();
    assert_eq!((written.entries, written.media.count), (0, 0));
    let (header, entries) = decode(&joined(|at| page(&folder.path(), at, PAGE_MAX)));
    assert!(entries.is_empty());
    assert_eq!(header.through, Through::new(mid(6), 7));
}

fn prompts(from: usize, count: usize) -> Vec<Value> {
    (from..from + count)
        .map(|at| json!({"id":mid(at),"type":"user","time":{"created":1000+at},"text":"sample"}))
        .collect()
}

#[tokio::test]
async fn a_long_chat_holds_no_more_messages_at_once_than_a_short_one() {
    let mut most = Vec::new();
    for count in [200, 5_000] {
        let chat = Chat::new(OPENCODE2, prompts(0, count)).await;
        let folder = Folder::new();
        let history = chat.runner.closed_history(&chat.reference).await.unwrap();
        let written = write_from(
            &chat.runner,
            &chat.reference,
            &history,
            None,
            facts(None, count as u64, &mid(count - 1)),
            Arc::new(|name| name.to_owned()),
            &folder.path(),
        )
        .await
        .unwrap();
        assert_eq!(written.entries, count as u64);
        most.push(history.held.most.load(Ordering::SeqCst));
    }
    assert_eq!(most, [PAGE, PAGE]);
}

#[tokio::test]
async fn pages_of_a_large_package_join_to_its_digest_and_name_what_they_refuse() {
    let large: Vec<u8> = (0..2_500_000u64).map(|n| ((n * n) >> 7) as u8).collect();
    let mut rows = prompts(0, 3);
    rows[0]["text"] = json!("x".repeat(1_500_000));
    rows[1]["files"] = json!([
        {"mime":"image/png","data":STANDARD.encode(&large),"source":{"type":"inline"}},
        {"mime":"image/webp","data":STANDARD.encode(&large),"source":{"type":"inline"}},
    ]);
    let chat = Chat::new(OPENCODE2, rows).await;
    let folder = Folder::new();
    let path = folder.path();
    let facts = facts(None, 3, &mid(2));
    let written = write(&chat.runner, &chat.reference, None, facts, &path)
        .await
        .unwrap();
    let first = page(&path, 0, PAGE_MAX).unwrap();
    assert_eq!(first.data.len() as u64, PAGE_MAX);
    for limit in [PAGE_MAX, 333_333] {
        let package = joined(|at| page(&path, at, limit));
        assert_eq!(sha256_hex(&package), written.sha256);
        assert_eq!(package.len() as u64, written.bytes);
    }

    // The same bytes under two types: two references, one file.
    let digest = sha256_hex(&large);
    assert_eq!(
        (written.media.count, written.media.bytes),
        (2, 2 * large.len() as u64)
    );
    assert_eq!(std::fs::read_dir(path.join("media")).unwrap().count(), 1);
    let (_, entries) = decode(&joined(|at| page(&path, at, PAGE_MAX)));
    let refs: Vec<_> = entries[1]
        .entry
        .parts
        .iter()
        .filter_map(|part| match part {
            Part::File(file) => Some((file.mime.as_str(), file.media_ref.clone())),
            _ => None,
        })
        .collect();
    assert_eq!(
        refs,
        [
            ("image/png", digest.clone()),
            ("image/webp", format!("{digest}.1"))
        ]
    );
    for (_, media_ref) in &refs {
        assert_eq!(
            joined(|at| media_page(&path, media_ref, at, PAGE_MAX)),
            large
        );
    }

    let field = |refused: Result<Page, Refusal>| {
        let error = refused.unwrap_err();
        assert_eq!(error.code, "invalid_params");
        error.detail.unwrap()["field"].as_str().unwrap().to_owned()
    };
    for limit in [0, PAGE_MAX + 1] {
        assert_eq!(field(page(&path, 0, limit)), "limit");
        assert_eq!(field(media_page(&path, &digest, 0, limit)), "limit");
    }
    for past in [0, 1] {
        assert_eq!(field(page(&path, written.bytes + past, 10)), "offset");
        let end = large.len() as u64 + past;
        assert_eq!(field(media_page(&path, &digest, end, 10)), "offset");
    }
    // Real files, but not references of this package.
    let named = format!("../media/{digest}");
    for unknown in ["", "../package.jsonl", "package.jsonl", &named] {
        assert_eq!(field(media_page(&path, unknown, 0, 10)), "media_ref");
    }

    std::fs::write(path.join("another.json"), b"{}").unwrap();
    remove(&path).unwrap();
    assert_eq!(folder.files(), ["another.json"]);
    for gone in [page(&path, 0, 10), media_page(&path, &digest, 0, 10)] {
        assert_eq!(gone.unwrap_err().code, "harness_move_package_gone");
    }
    remove(&path).unwrap();
    remove(&path.join("never-there")).unwrap();
}

/// Write the chat while its first message is held back, and change the chat meanwhile.
async fn changed(change: impl FnOnce(&Chat)) -> (Refusal, Vec<String>) {
    let chat = Arc::new(Chat::new(OPENCODE2, sample(OPENCODE2)).await);
    let folder = Folder::new();
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    *chat.host.message_gate.lock().unwrap() = Some(gate.clone());
    let task = tokio::spawn({
        let (chat, path) = (chat.clone(), folder.path());
        async move {
            let facts = facts(None, 7, &mid(6));
            write(&chat.runner, &chat.reference, None, facts, &path).await
        }
    });
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        while chat.host.messages_in_flight.load(Ordering::SeqCst) == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    change(&chat);
    gate.add_permits(1_000);
    (task.await.unwrap().unwrap_err(), folder.files())
}

#[tokio::test]
async fn a_chat_that_changes_while_it_is_written_leaves_no_package() {
    let undone = changed(|chat| {
        chat.runner
            .store
            .write(&chat.reference, |tx| tx.raise_history_version(1_000_000))
            .unwrap();
    })
    .await;
    let grown = changed(|chat| chat.add(OPENCODE2, prompts(7, 1))).await;
    for (error, files) in [undone, grown] {
        assert_eq!(error.code, "history_changed");
        assert_eq!(files, Vec::<String>::new());
    }
}

#[tokio::test]
async fn a_failure_in_the_middle_leaves_nothing_and_a_new_try_replaces_leftovers() {
    let mut rows = prompts(0, PAGE + 5);
    rows[0]["files"] = json!([{"mime":"image/png","data":PNG,"source":{"type":"inline"}}]);
    let last = rows.len();
    let folder = Folder::new();
    let path = folder.path();
    let through = || facts(None, last as u64, &mid(last - 1));

    let mut broken = rows.clone();
    broken[PAGE + 2]["files"] = json!([{"mime":"image/png","name":"gone.png",
        "source":{"type":"url","uri":"https://invalid.example/photo"}}]);
    let chat = Chat::new(OPENCODE2, broken).await;
    let error = write(&chat.runner, &chat.reference, None, through(), &path)
        .await
        .unwrap_err();
    assert_eq!(error.code, "closed_message_unavailable");
    assert_eq!(error.detail.unwrap()["ordinal"], PAGE as u64 + 3);
    assert_eq!(folder.files(), Vec::<String>::new());

    let unfinished = path.join(format!("spool-{}", uuid::Uuid::new_v4()));
    for (file, name) in [
        (unfinished.join("package.jsonl"), "unfinished"),
        (path.join("media/old"), "old"),
        (path.join("package.jsonl"), "old"),
    ] {
        std::fs::create_dir_all(file.parent().unwrap()).unwrap();
        std::fs::write(file, name).unwrap();
    }
    let chat = Chat::new(OPENCODE2, rows).await;
    write(&chat.runner, &chat.reference, None, through(), &path)
        .await
        .unwrap();
    let digest = sha256_hex(&STANDARD.decode(PNG).unwrap());
    let stored = format!("media/{digest}");
    assert_eq!(
        folder.files(),
        ["media", "media.jsonl", stored.as_str(), "package.jsonl"]
    );
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = |path: &Path| std::fs::metadata(path).unwrap().permissions().mode() & 0o777;
        for file in [stored.as_str(), "media.jsonl", "package.jsonl"] {
            assert_eq!(mode(&path.join(file)), 0o600, "{file}");
        }
        for dir in [path.clone(), path.join("media")] {
            assert_eq!(mode(&dir), 0o700, "{}", dir.display());
        }
    }
}

/// The destination decides what it does with such a block, so one odd old message never keeps
/// a chat from moving.
#[tokio::test]
async fn a_block_that_only_the_provider_reads_travels_by_its_kind() {
    let mut mystery = pi_rows();
    mystery[1]["message"]["content"][3] = json!({"type":"mystery","text":"unknown"});
    let mut search = claude_rows();
    search[1]["message"]["content"][3] =
        json!({"type":"server_tool_use","id":"search","name":"web_search","input":{}});
    for (harness, rows, kind) in [
        (PI, mystery, "pi.mystery"),
        (CLAUDE_CODE, search, "server_tool_use"),
    ] {
        let last = rows.last().unwrap()["id"].as_str().unwrap().to_owned();
        let facts = facts(None, rows.len() as u64, &last);
        let chat = Chat::new(harness, rows).await;
        let folder = Folder::new();
        write(&chat.runner, &chat.reference, None, facts, &folder.path())
            .await
            .unwrap();
        let (_, entries) = decode(&joined(|at| page(&folder.path(), at, PAGE_MAX)));
        let kinds: Vec<_> = entries[1]
            .entry
            .parts
            .iter()
            .filter_map(|part| match part {
                Part::Opaque(part) => Some(part.provider_kind.as_str()),
                _ => None,
            })
            .collect();
        assert_eq!(kinds.len(), 1, "{harness}");
        assert!(kinds[0].contains(kind), "{kinds:?}");
    }
}

#[tokio::test]
async fn what_a_package_cant_express_is_refused_by_message_and_kind() {
    // Pi puts no row between a call and its result. With one, the call isn't seen as answered
    // while the result still names it.
    let mut apart = pi_rows();
    apart.truncate(4);
    apart.insert(
        2,
        pi_row(
            40,
            1001,
            json!({"role":"system","content":[{"type":"text","text":"between"}],"timestamp":1}),
        ),
    );
    apart.insert(2, {
        let mut row = apart[2].clone();
        row["id"] = json!(mid(41));
        row
    });
    for (harness, rows, ordinal, why) in [(PI, apart, 5, "don't answer the calls")] {
        let last = rows.last().unwrap()["id"].as_str().unwrap().to_owned();
        let facts = facts(None, rows.len() as u64, &last);
        let chat = Chat::new(harness, rows).await;
        let folder = Folder::new();
        let error = write(&chat.runner, &chat.reference, None, facts, &folder.path())
            .await
            .unwrap_err();
        assert_eq!(error.code, "closed_message_unavailable", "{why}: {error:?}");
        assert!(error.message.contains(why), "{error:?}");
        assert_eq!(error.detail.unwrap()["ordinal"], ordinal, "{why}");
        assert_eq!(folder.files(), Vec::<String>::new());
    }
}

#[tokio::test]
async fn a_cut_result_keeps_its_counts() {
    for harness in HARNESSES {
        let rows = sample(harness);
        let last = rows.last().unwrap()["id"].as_str().unwrap().to_owned();
        let facts = facts(None, rows.len() as u64, &last);
        let reply = rows[1]["id"].as_str().unwrap().to_owned();
        let chat = Chat::new(harness, rows).await;
        let session = chat.runner.session(&chat.reference).unwrap().unwrap();
        let key = match harness {
            PI => format!("{}/{reply}/again", session.session),
            _ => format!("{reply}/again"),
        };
        chat.runner
            .store
            .write(&chat.reference, |tx| {
                tx.record_result_cut(&key, ResultCut::new(3, 40))
            })
            .unwrap();
        let folder = Folder::new();
        write(&chat.runner, &chat.reference, None, facts, &folder.path())
            .await
            .unwrap();
        let (_, entries) = decode(&joined(|at| page(&folder.path(), at, PAGE_MAX)));
        let cut: Vec<_> = entries
            .iter()
            .flat_map(|found| {
                let at = found.entry.source_entry;
                tools(&found.entry)
                    .filter_map(move |tool| Some((at, tool.call_id.clone(), tool.cut?)))
            })
            .collect();
        assert_eq!(
            cut,
            [(2, "again".into(), ResultCut::new(3, 40))],
            "{harness}"
        );
    }
}

/// A send that was delivered with a tool result: the apps find its card by the send id.
#[tokio::test]
async fn a_send_delivered_with_a_result_keeps_all_its_members() {
    for harness in [OPENCODE2, PI, CLAUDE_CODE] {
        let rows = sample(harness);
        let last = rows.last().unwrap()["id"].as_str().unwrap().to_owned();
        let after_a_move = facts(None, rows.len() as u64, &last);
        let facts = facts(None, rows.len() as u64, &last);
        let chat = Chat::new(harness, rows).await;
        let lineage = chat
            .runner
            .session(&chat.reference)
            .unwrap()
            .unwrap()
            .lineage;
        let call_key = match harness {
            PI => "other".to_owned(),
            CLAUDE_CODE => format!("{}/other", mid(1)),
            _ => format!("{}/again", mid(1)),
        };
        let call = call_key.rsplit('/').next().unwrap().to_owned();
        chat.runner
            .store
            .write(&chat.reference, |tx| {
                let key = json!(["sample-module", "sample-ride"]).to_string();
                tx.put_send(
                    &key,
                    &json!({"send_id":key,"lineage":lineage,"fields":{},
                        "delivery":"tool_result","run_id":"fixture-run",
                        "delivery_id":"sample-delivery","state":"accepted","first":false,
                        "accepted_at":1005,
                        "ordered":{"modes":["tool_result"],"sender":"sample-module",
                            "template":"wake-up","landed_as":"tool_result",
                            "tool_result":{"mid":mid(1),"part":4,"call_key":call_key,
                                "rendered":"A riding note","entry_mid":"sample-shadow",
                                "entry":"{}","at":1005,"forms":["tool_result","turn_system"]}}}),
                )
            })
            .unwrap();
        let folder = Folder::new();
        write(&chat.runner, &chat.reference, None, facts, &folder.path())
            .await
            .unwrap();
        let (_, entries) = decode(&joined(|at| page(&folder.path(), at, PAGE_MAX)));
        let delivered: Vec<_> = entries
            .iter()
            .flat_map(|found| {
                let at = found.entry.source_entry;
                tools(&found.entry)
                    .filter(|tool| !tool.delivered.is_empty())
                    .map(move |tool| {
                        let sent = serde_json::to_value(&tool.delivered).unwrap();
                        (at, tool.call_id.clone(), sent)
                    })
            })
            .collect();
        let sent = json!([{"sender":"sample-module","template":"wake-up","send_id":"sample-ride",
            "text":"A riding note","text_bytes":13,"forms":["tool_result","turn_system"]}]);
        assert_eq!(delivered, [(2, call.clone(), sent)], "{harness}");

        // The read's own notice names where the result is stored.
        let noticed: Vec<_> = entries
            .iter()
            .flat_map(|found| {
                let facts = found.entry.facts.iter();
                facts.flat_map(|facts| &facts.notices).map(move |notice| {
                    let slot = found.slots[notice.part as usize].clone();
                    (found, notice.send_id.as_str(), slot)
                })
            })
            .collect();
        let [(found, "sample-ride", slot)] = &noticed[..] else {
            panic!("{harness}: {} notices", noticed.len());
        };
        match slot {
            OriginalSlot::Part(index) => {
                assert_eq!(harness, OPENCODE2);
                assert!(matches!(&found.entry.parts[*index],
                    Part::Tool(tool) if tool.call_id == call));
            }
            _ => assert_ne!(harness, OPENCODE2),
        }

        // After a change of harness the note is part of the result's own text. A reader that
        // found the notice, too, would show the note to the model twice.
        let mid = found.entry.source_mid.clone();
        let facts = json!({"notices":[{"part":0,"call_key":call_key,"send_id":"sample-ride",
            "sender":"sample-module","text":"A riding note","delivered_as":"tool_result"}]});
        let beside = Beside {
            facts: serde_json::from_value(facts).unwrap(),
            ..Beside::default()
        };
        let moved = MovedMessage {
            mid,
            written_at: 1005,
            beside: Some(beside),
        };
        chat.runner
            .store
            .write(&chat.reference, |tx| moved.insert(tx.tx, &chat.reference))
            .unwrap();
        let folder = Folder::new();
        write(
            &chat.runner,
            &chat.reference,
            None,
            after_a_move,
            &folder.path(),
        )
        .await
        .unwrap();
        let (_, entries) = decode(&joined(|at| page(&folder.path(), at, PAGE_MAX)));
        let facts = entries
            .iter()
            .filter_map(|found| found.entry.facts.as_ref());
        assert_eq!(
            facts.flat_map(|facts| &facts.notices).count(),
            0,
            "{harness}"
        );
    }
}

/// A part that is left out of requests stays left out after a move, whatever its kind.
#[tokio::test]
async fn an_omitted_part_of_every_kind_stays_omitted() {
    let chat = Chat::new(OPENCODE2, sample(OPENCODE2)).await;
    let history = chat.runner.closed_history(&chat.reference).await.unwrap();
    for omitted in [true, false] {
        let page = chat
            .runner
            .in_use_page(&history, 1, 2, PAGE_BYTES, None)
            .await
            .unwrap();
        let folder = Folder::new();
        let mut draft = Draft::start(folder.path()).unwrap();
        let mut kinds = std::collections::BTreeSet::new();
        for mut message in page.messages {
            for part in &mut message.message.entry.parts {
                part.omitted = omitted;
            }
            let name = |name: &str| name.to_owned();
            let entry = entry::entry(OPENCODE2, &message, &name, |medium| {
                draft.media.keep(medium)
            })
            .unwrap();
            for part in &entry.parts {
                let part = serde_json::to_value(part).unwrap();
                let kind = part["kind"].as_str().unwrap().to_owned();
                assert_eq!(part["omitted"] == true, omitted, "{kind}");
                kinds.insert(kind);
            }
        }
        assert!(kinds.iter().eq(["file", "reasoning", "text", "tool"]));
    }
}

/// A picture that nobody has any more doesn't hold up the chat. The package says so, and whoever
/// asks for its bytes learns that asking again is no use.
#[tokio::test]
async fn a_picture_that_is_gone_is_named_as_gone() {
    let chat = Chat::new(OPENCODE2, sample(OPENCODE2)).await;
    let history = chat.runner.closed_history(&chat.reference).await.unwrap();
    let page = chat
        .runner
        .in_use_page(&history, 1, 2, PAGE_BYTES, None)
        .await
        .unwrap();
    let media = page.messages.into_iter().flat_map(|row| row.message.media);
    let mut picture = media.into_iter().next().unwrap();
    let (sha256, size) = (picture.bytes.sha256(), picture.bytes.size());
    for is_gone in [false, true] {
        if is_gone {
            picture.bytes = thalamus_harness_archive::MediumBytes::gone(sha256.as_str(), size);
        }
        let folder = Folder::new();
        let mut draft = Draft::start(folder.path()).unwrap();
        draft.media.keep(&picture).unwrap();
        let found = medium(draft.media.folder.parent().unwrap(), &sha256, size);
        if is_gone {
            let refused = found.unwrap_err();
            assert_eq!(refused.code, "harness_move_media_gone");
            assert_eq!(refused.detail, Some(json!({"sha256": sha256})));
        } else {
            assert_eq!(found.unwrap().unwrap().len() as u64, size);
        }
    }
}

#[tokio::test]
async fn a_package_that_reads_back_differently_is_refused() {
    let chat = Chat::new(OPENCODE2, prompts(0, 1)).await;
    let history = chat.runner.closed_history(&chat.reference).await.unwrap();
    // The changed package still decodes, so only its digest tells.
    let change: fn(&Path) = |path| {
        let written = std::fs::read_to_string(path).unwrap();
        let changed = written.replace("sample", "simple");
        assert_ne!(written, changed);
        decode(changed.as_bytes());
        std::fs::write(path, changed).unwrap();
    };
    for before_read_back in [None, Some(change)] {
        let page = chat
            .runner
            .in_use_page(&history, 1, 1, PAGE_BYTES, None)
            .await
            .unwrap();
        let folder = Folder::new();
        let mut draft = Draft::start(folder.path()).unwrap();
        for message in page.messages {
            draft.add(OPENCODE2, message, &str::to_owned).unwrap();
        }
        draft.before_read_back = before_read_back;
        let source = Source::new(
            "thalamus-harness".into(),
            OPENCODE2.into(),
            "chat".into(),
            Model::new("anthropic".into(), "claude-opus-5".into()),
        );
        let header = Header::new(
            "pkg_test".into(),
            source,
            Through::new(mid(0), 1),
            1,
            MediaTotals::new(0, 0),
            1,
        );
        let encoded = draft.encode(header);
        drop(draft);
        assert_eq!(folder.files(), Vec::<String>::new());
        if before_read_back.is_none() {
            encoded.unwrap();
        } else {
            let error = encoded.unwrap_err();
            assert_eq!(error.code, "unavailable");
            assert!(error.message.contains("read back"), "{error:?}");
        }
    }
}
