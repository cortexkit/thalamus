//! Recorded samples of closed messages, for the modules that read them.
//!
//! `sealed-pairs-v1.5` has each harness's full chat read twice: from the harness's own store and
//! from its sealed file, and the sealed file itself. OpenCode 2's first messages are also read once
//! in each media mode, because pictures and results look different in each. `neutral-samples-v1` and
//! `neutral-samples-v1.1` have the messages that go into the sealed form; the archive crate's tests
//! add the stored rows to them.
//!
//! The samples are written into `THALAMUS_SEALED_SAMPLE_DIR` when it is set. Without it, each test
//! compares the committed ones with what the same chats give now.

use std::path::{Path, PathBuf};

use base64::{engine::general_purpose::STANDARD, Engine as _};
use thalamus_harness_archive::{
    add_key, no_keys, normalize, part_folders, DeploymentKey, PartName, SealedPart, Store,
    HARNESSES,
};

use super::super::files::{ClosedFiles, ClosedKeys};
use super::*;
use crate::runner::store::tool_call_records::{CallState, ToolCallRecord};

/// The key of every sample. It protects nothing and is published with them.
const TEST_KEY: [u8; 32] = [0x5a; 32];

struct TestKey;

#[async_trait::async_trait]
impl ClosedKeys for TestKey {
    async fn load(&self, ring: &DeploymentKey, _every: bool) -> Result<(), String> {
        add_key(ring, 1, &TEST_KEY, true);
        Ok(())
    }
}

/// A sample folder, where it is committed and where a new recording goes.
struct Samples {
    committed: PathBuf,
    recorded: Option<PathBuf>,
}

impl Samples {
    fn of(folder: &str, set: &str) -> Self {
        let recorded = std::env::var_os("THALAMUS_SEALED_SAMPLE_DIR");
        Self {
            committed: Path::new(env!("CARGO_MANIFEST_DIR")).join(folder).join(set),
            recorded: recorded.map(|folder| PathBuf::from(folder).join(set)),
        }
    }

    /// Write `value` as sample `name`, or compare it with the committed one.
    fn keep(&self, name: &str, value: &Value) {
        if let Some(folder) = &self.recorded {
            let file = folder.join(name);
            std::fs::create_dir_all(file.parent().unwrap()).unwrap();
            let text = serde_json::to_string_pretty(value).unwrap() + "\n";
            for sensitive in ["/Users/", "/home/", "/tmp/", "Bearer ", "sk-"] {
                assert!(!text.contains(sensitive), "{name}: {sensitive}");
            }
            std::fs::write(file, text).unwrap();
        } else {
            let text = std::fs::read_to_string(self.committed.join(name))
                .unwrap_or_else(|error| panic!("{name}: {error}"));
            let kept: Value = serde_json::from_str(&text).unwrap();
            assert_eq!(
                &kept, value,
                "{name} changed: record a new version of the set"
            );
        }
    }
}

/// The full chat of `harness`, with one more message that stays in use when the chat moves. The
/// runner's index has the harness's own times, as it takes them in from a real harness. Claude
/// Code's messages have none, so there it has the time at which the runner saw them.
async fn chat_with_one_in_use(harness: &'static str) -> Chat {
    with_one_in_use(harness, full_chat(harness).await).await
}

pub(super) async fn with_one_in_use(harness: &'static str, chat: Chat) -> Chat {
    chat.add(harness, vec![in_use(harness)]);
    if harness != CLAUDE_CODE {
        let entries = chat.entries().await;
        chat.runner
            .store
            .write(&chat.reference, |tx| {
                for entry in &entries {
                    let changed = tx.tx.execute(
                        "UPDATE harness_runner_entry SET written_at=?3 WHERE session_ref=?1 AND mid=?2",
                        rusqlite::params![tx.session_ref, entry.mid, entry.written_at as i64],
                    )?;
                    assert_eq!(changed, 1);
                }
                Ok(())
            })
            .unwrap();
    }
    chat
}

/// The chat of the pairs. The runner dispatched its first call to a module, under the definition
/// `PIN`, and got the answer: a reader shows the call's card and how long it took from that.
/// `reported` is whether Claude Code said when the call started.
pub(super) async fn chat_with_a_dispatched_call(harness: &'static str, reported: bool) -> Chat {
    let mut rows = sample_rows(harness);
    if harness == CLAUDE_CODE && reported {
        rows[1]["reported_start"] = json!(STARTED);
    }
    if harness == OPENCODE2 {
        // OpenCode 2 records a call's times itself.
        rows[1]["content"][2]["time"] =
            json!({"created": STARTED - 1, "ran": STARTED, "completed": FINISHED});
    }
    let chat = with_one_in_use(harness, chat_of(harness, rows).await).await;
    let page = chat.read(harness, 100).await;
    let mut rows = page["messages"].as_array().unwrap().iter();
    let call = rows.find_map(|row| row["tool_calls"].get(0));
    let call = call.expect("the chat has a call");
    let key = call["call_key"].as_str().unwrap();
    let record = ToolCallRecord {
        call_key: key.into(),
        tool_call_id: call["tool_call_id"].as_str().unwrap().into(),
        incarnation: "fixture-lane".into(),
        provider: "fixture-tools".into(),
        tool_route: None,
        tool: "echo".into(),
        schema_pin: PIN.repeat(64),
        args_digest: "fixture".into(),
        args: None,
        execution_mode: None,
        scope: "{}".into(),
        deadline_at: 10_000,
        state: CallState::Dispatched,
        outcome: None,
        provider_key: key.into(),
        dispatches: 1,
        withdrawal: None,
        pre_tool: None,
    };
    let outcome = json!({"outcome": "completed", "result": {"content": []}});
    chat.runner
        .store
        .write(&chat.reference, |tx| {
            assert!(tx.record_tool_call(&record, STARTED)?);
            tx.record_timed_call_dispatch(key, &record.provider, &record.schema_pin, STARTED)?;
            assert!(tx.settle_tool_call(key, &record.incarnation, 1, &outcome, FINISHED)?);
            Ok(())
        })
        .unwrap();
    chat
}

const PIN: &str = "b";
const STARTED: u64 = 1_100;
const FINISHED: u64 = 1_900;

/// The dispatched call in a page of `session.read` or `session.history`: its definition and times.
fn dispatched(page: &Value) -> Option<[Value; 3]> {
    let rows = page["messages"].as_array()?.iter();
    let calls = rows.flat_map(|row| {
        let times = row["tool_times"].as_array();
        let parts = row["row"]["parts"].as_array();
        times.into_iter().chain(parts).flatten()
    });
    let mut pinned = calls.filter(|call| call["schema_pin"].is_string());
    let call = pinned.next()?;
    assert!(pinned.next().is_none(), "one call was dispatched");
    Some(["schema_pin", "started_at", "finished_at"].map(|name| call[name].clone()))
}

pub(super) fn in_use(harness: &str) -> Value {
    let text = "And one more thing";
    match harness {
        OPENCODE2 => {
            json!({"id": "fixture-last", "type": "user", "time": {"created": 1203}, "text": text})
        }
        PI => {
            json!({"id": "fixture-last", "type": "message", "timestamp": "2026-01-01T00:00:03.000Z",
            "message": {"role": "user", "content": [{"type": "text", "text": text}]}})
        }
        CLAUDE_CODE => json!({"id": "fixture-last", "type": "message", "role": "user",
            "time": {"created": 1203}, "message": {"role": "user", "content": text}}),
        _ => json!({"id": "step-9", "role": "user", "kind": "prompt", "status": 3,
            "stepDigest": "fixture-9", "createdAt": 1203, "parts": [{"text": text}]}),
    }
}

/// The three answers about the chat's first `count` messages: `session.read` with all display
/// facts, `session.history` in display form, and `session.entries` in full.
pub(super) async fn answers(
    chat: &Chat,
    harness: &str,
    count: usize,
    sealed: bool,
) -> [(&'static str, Value); 3] {
    let mut reader = chat.binding.clone();
    reader.neutral_roles = true;
    let ask = async |history: bool, mut request: Value| -> Value {
        if sealed {
            request["include_sealed"] = json!(true);
        }
        let answer = async {
            match history {
                true => chat.runner.history(&reader, &request).await,
                false => chat.runner.read(&reader, &request).await,
            }
        };
        let answer = crate::runner::recovery_reads::LOCAL_BODIES
            .scope((), answer)
            .await
            .unwrap_or_else(|error| panic!("{harness}, {request}: {error:?}"));
        serde_json::from_str(&answer).unwrap()
    };
    let mut read = json!({"from_ordinal": 1, "limit": count, "include_display_facts": true,
        "include_rich_ui": true});
    if crate::runner::reply_method::enabled(harness) {
        read["include_reply_method"] = json!(true);
    }
    // The published samples of Antigravity were recorded before its chats had pictures, so they
    // are read as they were then.
    if harness != ANTIGRAVITY {
        read["media"] = json!("media_refs");
        read["tool_media"] = json!("refs");
    }
    let history = json!({"from_ordinal": 1, "limit": count, "form": "display"});
    let entries = json!({"select": {"by": "after", "limit": count}, "detail": "full"});
    let entries = chat
        .runner
        .compaction_serve(&chat.binding, "session.entries", entries);
    [
        ("session-read", ask(false, read).await),
        ("session-history-display", ask(true, history).await),
        ("session-entries", entries.await.unwrap()),
    ]
}

/// The first four closed messages, among them a picture and a result with one, as `session.read`
/// answers them in each media mode.
async fn media_modes(chat: &Chat) -> Value {
    let mut asked = Vec::new();
    for media in [
        json!({}),
        json!({"media": "inline"}),
        json!({"media": "blocks"}),
        json!({"media": "media_refs"}),
        json!({"media": "media_refs", "tool_media": "refs"}),
        json!({"media": "descriptors"}),
    ] {
        let mut request = json!({"from_ordinal": 1, "limit": 4, "include_sealed": true});
        let members = media.as_object().unwrap().clone();
        request.as_object_mut().unwrap().extend(members);
        let answer = chat.runner.read(&chat.binding, &request);
        let answer = crate::runner::recovery_reads::LOCAL_BODIES
            .scope((), answer)
            .await
            .unwrap_or_else(|error| panic!("{request}: {error:?}"));
        let answer: Value = serde_json::from_str(&answer).unwrap();
        asked.push(json!({"request": request, "answer": answer}));
    }
    json!(asked)
}

/// Seal `messages` under the data folder `data` in steps of one tool turn.
pub(super) async fn seal(data: &Path, harness: &str, messages: &[ClosedMessage]) -> SealedPart {
    let keys = no_keys();
    add_key(&keys, 1, &TEST_KEY, true);
    let store = Store::open(&part_folders(data, HARNESSES)[0], keys);
    let name = PartName {
        project_root: "closed-history".into(),
        harness: HARNESSES.into(),
        session: format!("part_sample_{harness}"),
    };
    let mut writer = store.create_part(name, 1, 0).await.unwrap();
    let mut from = 0;
    loop {
        let answers = messages[from + 1..]
            .iter()
            .take_while(|message| !message.results.is_empty());
        let to = from + 1 + answers.count();
        let step = &messages[from..to];
        let ids = step.iter().map(|message| message.entry.mid.clone());
        writer.begin_step(ids.collect()).unwrap();
        writer.append_page(step.to_vec()).await.unwrap();
        let part = writer.seal(1_000).await.unwrap();
        if to == messages.len() {
            return part;
        }
        from = to;
    }
}

/// The chat on `harness` as a move leaves it: its closed messages are only in the sealed `part`
/// under the data folder `data`, and `row` is the message in use at which its view cuts.
pub(super) async fn moved(
    harness: &'static str,
    data: &Path,
    part: &SealedPart,
    row: Value,
) -> Chat {
    let cut = crate::neutral::views::WindowBase {
        through: row["id"].as_str().unwrap().to_owned(),
        ordinal: part.through.ordinal + 1,
        checkpoint: part.through.tag_checkpoint + 1,
    };
    let chat = Chat::after(harness, vec![row], Some(part.through.clone())).await;
    let sessions = &chat.runner.compaction().unwrap().sessions;
    let mut stored = sessions.store_for_test().load(&chat.reference).unwrap();
    Arc::make_mut(&mut stored.views).base = Some(cut);
    sessions
        .store_for_test()
        .put(&chat.reference, &stored)
        .unwrap();
    chat.runner
        .set_closed_files(ClosedFiles::new(data, Arc::new(TestKey)));
    chat.runner
        .store
        .write(&chat.reference, |tx| {
            let through = &part.through;
            tx.start_closed_part(
                "part_own",
                through.ordinal + 1,
                through.tag_checkpoint,
                std::slice::from_ref(part),
                1,
            )
        })
        .unwrap();
    chat
}

/// Where `own` and `sealed` differ, as `path: reason`. Array items are named `[]`, so that one
/// line stands for the same difference in every row.
pub(super) fn differences(own: &Value, sealed: &Value, path: &str, found: &mut Vec<String>) {
    match (own, sealed) {
        (Value::Object(own), Value::Object(sealed)) => {
            let names: std::collections::BTreeSet<_> = own.keys().chain(sealed.keys()).collect();
            for name in names {
                let path = format!("{path}.{name}");
                match (own.get(name), sealed.get(name)) {
                    (Some(own), Some(sealed)) => differences(own, sealed, &path, found),
                    (Some(_), None) => found.push(format!("{path}: only in the harness's store")),
                    _ => found.push(format!("{path}: only in the sealed file")),
                }
            }
        }
        (Value::Array(own), Value::Array(sealed)) if own.len() == sealed.len() => {
            for (own, sealed) in own.iter().zip(sealed) {
                differences(own, sealed, &format!("{path}[]"), found);
            }
        }
        (own, sealed) if own == sealed => {}
        _ => found.push(format!("{path}: another value")),
    }
}

pub(super) async fn closed(chat: &Chat, count: usize) -> Vec<ClosedMessage> {
    let history = chat.runner.closed_history(&chat.reference).await.unwrap();
    let page = chat
        .runner
        .closed_page(&history, 1, count, 10 << 20, None)
        .await
        .unwrap();
    assert_eq!(page.messages.len(), count);
    page.messages
}

#[tokio::test]
async fn neutral_roles_are_per_reader_not_per_session() {
    let chat = chat_with_a_dispatched_call(PI, true).await;
    for (history, request) in [
        (false, json!({"from_ordinal":1})),
        (false, json!({"from_ordinal":1,"media":"descriptors"})),
        (true, json!({"from_ordinal":1})),
        (true, json!({"from_ordinal":1,"form":"display"})),
    ] {
        let read = async |neutral| -> Value {
            let mut reader = chat.binding.clone();
            reader.neutral_roles = neutral;
            let page = crate::runner::recovery_reads::LOCAL_BODIES
                .scope((), async {
                    if history {
                        chat.runner.history(&reader, &request).await
                    } else {
                        chat.runner.read(&reader, &request).await
                    }
                })
                .await
                .unwrap();
            serde_json::from_str(&page).unwrap()
        };
        let mut legacy = read(false).await;
        let neutral = read(true).await;
        assert_eq!(legacy, read(false).await);
        if request["form"] != "display" {
            let mut results = 0;
            for entry in legacy["messages"].as_array_mut().unwrap() {
                if entry["role"] == "toolResult" {
                    entry["role"] = json!("tool");
                    results += 1;
                }
            }
            assert!(results > 0, "{request}, history={history}");
        }
        assert_eq!(legacy, neutral, "{request}, history={history}");
    }
}

#[tokio::test]
async fn a_chat_reads_the_same_from_its_harness_and_from_its_sealed_file() {
    let samples = Samples::of("test-vectors", "sealed-pairs-v1.5");
    let mut found = BTreeMap::<String, Vec<&str>>::new();
    for harness in [OPENCODE2, PI, CLAUDE_CODE, ANTIGRAVITY] {
        let chat = chat_with_a_dispatched_call(harness, true).await;
        let count = chat.entries().await.len() - 1;
        let messages = closed(&chat, count).await;
        let own = answers(&chat, harness, count, false).await;
        // A committed sealed file is read, not written again: its keys and names are random.
        let folder = tempfile::tempdir().unwrap();
        let part = match &samples.recorded {
            Some(_) => {
                let part = seal(folder.path(), harness, &messages).await;
                let leases = part_folders(folder.path(), HARNESSES)[0].join("leases");
                std::fs::remove_dir_all(leases).unwrap();
                samples.keep(&format!("{harness}/{SEALED_FILES}"), &packed(folder.path()));
                let named = serde_json::to_value(&part).unwrap();
                samples.keep(&format!("{harness}/part.json"), &named);
                let key: String = TEST_KEY.iter().map(|byte| format!("{byte:02x}")).collect();
                let key = json!({"id": 1, "key": key, "note": "a test key, published on purpose"});
                samples.keep(&format!("{harness}/test-key.json"), &key);
                part
            }
            None => {
                let committed = samples.committed.join(harness);
                unpack(&committed.join(SEALED_FILES), folder.path());
                let part = committed.join("part.json");
                serde_json::from_str(&std::fs::read_to_string(part).unwrap()).unwrap()
            }
        };
        let destination = moved(harness, folder.path(), &part, in_use(harness)).await;
        let sealed = answers(&destination, harness, count, true).await;
        let reader = destination.runner.closed_files().unwrap();
        let stored = reader.reader(&part).await.unwrap().page(1, 512).await;
        for (stored, message) in stored.unwrap().into_iter().zip(&messages) {
            assert_eq!(stored, normalize(message.clone()).unwrap(), "{harness}");
        }
        for ((name, own), (_, sealed)) in own.iter().zip(&sealed).take(2) {
            let expected = [json!(PIN.repeat(64)), json!(STARTED), json!(FINISHED)];
            assert_eq!(
                dispatched(sealed),
                Some(expected.clone()),
                "{harness} {name}"
            );
            assert_eq!(dispatched(own), Some(expected), "{harness} {name}");
        }
        if harness == OPENCODE2 {
            samples.keep(
                "opencode2/session-read-media-modes.sealed.json",
                &media_modes(&destination).await,
            );
        }
        for ((name, own), (_, sealed)) in own.iter().zip(&sealed) {
            if *name == "session-read" {
                let speakers = |page: &Value| {
                    page["messages"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .map(|row| json!([row["ordinal"], row["mid"], row["role"]]))
                        .collect::<Vec<_>>()
                };
                assert_eq!(speakers(own), speakers(sealed), "{harness}");
            }
            samples.keep(&format!("{harness}/{name}.harness.json"), own);
            samples.keep(&format!("{harness}/{name}.sealed.json"), sealed);
            let mut paths = Vec::new();
            differences(own, sealed, name, &mut paths);
            for path in paths {
                let harnesses = found.entry(path).or_default();
                if harnesses.last() != Some(&harness) {
                    harnesses.push(harness);
                }
            }
        }
    }
    let found = json!(found);
    println!("{found:#}");
    samples.keep("differences.json", &found);
}

/// The files of a module's data folder, each path with its bytes in base64. The storage library's
/// paths are too long for a Windows checkout of this repository.
const SEALED_FILES: &str = "sealed-files.json";

fn packed(folder: &Path) -> Value {
    fn add(folder: &Path, at: &str, files: &mut serde_json::Map<String, Value>) {
        for item in std::fs::read_dir(folder).unwrap() {
            let item = item.unwrap();
            let at = format!("{at}{}", item.file_name().to_str().unwrap());
            if item.file_type().unwrap().is_dir() {
                add(&item.path(), &format!("{at}/"), files);
            } else {
                let bytes = std::fs::read(item.path()).unwrap();
                files.insert(at, json!(STANDARD.encode(bytes)));
            }
        }
    }
    let mut files = serde_json::Map::new();
    add(folder, "", &mut files);
    files.sort_keys();
    Value::Object(files)
}

fn unpack(file: &Path, folder: &Path) {
    let files: BTreeMap<String, String> =
        serde_json::from_slice(&std::fs::read(file).unwrap()).unwrap();
    for (path, bytes) in files {
        let path = folder.join(path);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, STANDARD.decode(bytes).unwrap()).unwrap();
    }
}

/// A closed message as the samples have it.
fn sample(message: &ClosedMessage) -> Value {
    let media = message.media.iter().map(|medium| {
        json!({"part": medium.part, "attachment": medium.attachment, "mime": medium.mime,
            "bytes": STANDARD.encode(medium.bytes.read().unwrap().as_slice())})
    });
    let cuts = message.result_forms.iter();
    let cuts: BTreeMap<_, _> = cuts.map(|form| (&form.part, form.cut)).collect();
    json!({
        "entry": message.entry, "tag_base": message.tag_base, "facts": message.facts,
        "results": result_places(&message.results), "results_inline": message.results_inline,
        "media": media.collect::<Vec<_>>(), "cuts": cuts, "listed": message.listed,
    })
}

#[tokio::test]
async fn the_messages_of_each_harness_are_the_ones_the_storage_tests_use() {
    let samples = |set| Samples::of("../thalamus-harness-archive/test-vectors", set);
    for (harness, set) in [
        (OPENCODE2, "neutral-samples-v1"),
        (PI, "neutral-samples-v1"),
        (CLAUDE_CODE, "neutral-samples-v1.2"),
        (ANTIGRAVITY, "neutral-samples-v1"),
    ] {
        let chat = chat_with_one_in_use(harness).await;
        let count = chat.entries().await.len() - 1;
        let messages = closed(&chat, count).await;
        let messages: Vec<_> = messages.iter().map(sample).collect();
        samples(set).keep(&format!("{harness}-full/messages.json"), &json!(messages));
    }
    let messages = closed(&lost_numbers().await, 8).await;
    let messages: Vec<_> = messages.iter().map(sample).collect();
    samples("neutral-samples-v1").keep("opencode2-lost-numbers/messages.json", &json!(messages));

    // Pi's chat once more, whose first result the runner cut for the model.
    let chat = chat_with_one_in_use(PI).await;
    chat.runner
        .store
        .write(&chat.reference, |tx| {
            tx.record_result_cut("s1/msg_00000001/call_1", ResultCut::new(120, 48_000))
        })
        .unwrap();
    let count = chat.entries().await.len() - 1;
    let messages = closed(&chat, count).await;
    let messages: Vec<_> = messages.iter().map(sample).collect();
    samples("neutral-samples-v1.1").keep("pi-cut/messages.json", &json!(messages));
}

/// Eight messages with one number each. Those of the third to the fifth are lost: the stretch
/// used numbers from 3 to 7, more than its messages have parts.
async fn lost_numbers() -> Chat {
    let rows = (0..8)
        .map(|at| {
            json!({"id": mid(at), "type": "user", "time": {"created": at + 500}, "text": "sample"})
        })
        .collect();
    let chat = Chat::new(OPENCODE2, rows).await;
    let session = chat.runner.session(&chat.reference).unwrap().unwrap();
    let store = &chat.runner.store;
    store
        .write(&chat.reference, |tx| {
            let given = |at: usize| Some((at as u64, at as u64));
            let numbers: Vec<_> = (0..8)
                .map(|at| (mid(at), given(if at < 5 { at + 1 } else { at + 3 })))
                .collect();
            tx.seed_message_numbers(&session.lineage, &numbers, true)?;
            use crate::runner::store::number_unknown::{Cause, Kind};
            tx.fix_numbers_unknown(
                &session.lineage,
                Kind::Down,
                3,
                5,
                2,
                7,
                Some(&mid(4)),
                Cause::CountMissed,
            )
        })
        .unwrap();
    chat
}

#[tokio::test]
async fn lost_numbers_stay_lost_in_the_sealed_file_and_no_later_part_gets_one() {
    let chat = lost_numbers().await;
    let messages = closed(&chat, 8).await;
    let bases: Vec<_> = messages
        .iter()
        .map(|message| message.tag_base.unwrap())
        .collect();
    assert_eq!(bases, [0, 1, 7, 7, 7, 7, 8, 9]);
    let unknown: Vec<_> = messages.iter().map(|m| m.entry.numbers_unknown).collect();
    assert_eq!(
        unknown,
        [1, 2, 3, 4, 5, 6, 7, 8].map(|at| (3..=5).contains(&at))
    );
    // A page that starts inside the stretch or after it knows the same.
    let history = chat.runner.closed_history(&chat.reference).await.unwrap();
    for first in 1..=8 {
        let page = chat
            .runner
            .closed_page(&history, first, 1, 1 << 20, None)
            .await
            .unwrap();
        assert_eq!(
            page.messages,
            messages[first as usize - 1..][..1],
            "{first}"
        );
    }

    let folder = tempfile::tempdir().unwrap();
    // The part ends inside the stretch: the numbers it can have used are taken all the same.
    let part = seal(folder.path(), "short", &messages[..4]).await;
    assert_eq!(part.through.tag_checkpoint, 7);
    let part = seal(folder.path(), OPENCODE2, &messages).await;
    let moved = moved(OPENCODE2, folder.path(), &part, in_use(OPENCODE2)).await;
    let tagged = async |tag| {
        moved
            .runner
            .closed_tag(&moved.reference, &part.through, tag)
            .await
            .unwrap()
    };
    use thalamus_harness_archive::Numbered;
    for tag in 3..=7 {
        assert_eq!(tagged(tag).await, Numbered::Unknown, "{tag}");
    }
    for (tag, ordinal) in [(1, 1), (2, 2), (8, 6), (10, 8)] {
        let found = tagged(tag).await;
        assert!(
            matches!(&found, Numbered::Row(row) if row.closed.entry.ordinal == ordinal),
            "{tag}: {found:?}"
        );
    }
    assert_eq!(tagged(11).await, Numbered::Nothing);
    // The provider is told so by name, as before the messages were sealed.
    let ask = json!({"select": {"by": "tags", "tags": [2, 5]}, "detail": "full"});
    let refused = moved
        .runner
        .compaction_serve(&moved.binding, "session.entries", ask)
        .await
        .unwrap_err();
    assert_eq!(refused.code, "numbers_unknown", "{refused:?}");
}

/// Claude Code's hooks can miss a call. Its display row still shows the definition and the times,
/// from the runner's records, and so does the row of the sealed message.
#[tokio::test]
async fn a_call_whose_start_claude_code_never_reported_keeps_its_pin_and_times() {
    let chat = chat_with_a_dispatched_call(CLAUDE_CODE, false).await;
    let count = chat.entries().await.len() - 1;
    let recorded = [json!(PIN.repeat(64)), json!(STARTED), json!(FINISHED)];
    let [(_, read), (_, shown), _] = answers(&chat, CLAUDE_CODE, count, false).await;
    assert_eq!(dispatched(&read), None);
    assert_eq!(dispatched(&shown), Some(recorded.clone()));

    let folder = tempfile::tempdir().unwrap();
    let messages = closed(&chat, count).await;
    let part = seal(folder.path(), CLAUDE_CODE, &messages).await;
    let moved = moved(CLAUDE_CODE, folder.path(), &part, in_use(CLAUDE_CODE)).await;
    let [(_, read), (_, shown), _] = answers(&moved, CLAUDE_CODE, count, true).await;
    assert_eq!(dispatched(&read), Some(recorded.clone()));
    assert_eq!(dispatched(&shown), Some(recorded));
}
