//! The stored rows of the recorded chats in the sets `neutral-samples-*`: `messages.json` goes in,
//! `rows.json` comes out. The harness runner's tests record the messages.
//!
//! With `THALAMUS_SEALED_SAMPLE_DIR` the messages are read there and the rows written beside
//! them. Without it the committed set is checked.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use base64::{engine::general_purpose::STANDARD, Engine as _};
use broca_session_store::session::ImportMedia;
use cortexkit_role_llm_runner::tool_result_limit::ResultCut;
use serde::Deserialize;

use super::*;
use crate::Medium;

const SETS: [&str; 3] = [
    "neutral-samples-v1",
    "neutral-samples-v1.1",
    "neutral-samples-v1.2",
];

#[derive(Deserialize)]
struct Message {
    entry: Entry,
    tag_base: u64,
    facts: Map<String, Value>,
    results: Vec<Place>,
    results_inline: bool,
    media: Vec<File>,
    cuts: BTreeMap<String, ResultCut>,
    listed: bool,
}

#[derive(Deserialize)]
struct Place {
    call: u64,
    call_id: String,
    index: usize,
}

#[derive(Deserialize)]
struct File {
    part: String,
    attachment: Option<String>,
    mime: String,
    bytes: String,
}

impl From<Message> for ClosedMessage {
    fn from(message: Message) -> Self {
        let places = message.results.into_iter();
        let files = message.media.into_iter();
        // The samples give the cuts by part; the message has them in the order of its parts.
        let mut cuts = message.cuts;
        let forms = message.entry.parts.iter().filter_map(|part| {
            let cut = cuts.remove(&part.id)?;
            Some(super::cut_form(&part.id, cut))
        });
        let result_forms = forms.collect();
        Self {
            entry: message.entry,
            left_out: Default::default(),
            tag_base: Some(message.tag_base),
            facts: message.facts,
            results: places
                .map(|place| super::place(place.call, &place.call_id, place.index))
                .collect(),
            results_inline: message.results_inline,
            result_forms,
            media: files
                .map(|file| Medium {
                    part: file.part,
                    attachment: file.attachment,
                    mime: file.mime,
                    bytes: STANDARD.decode(file.bytes).unwrap().into(),
                })
                .collect(),
            signatures: Vec::new(),
            listed: message.listed,
        }
    }
}

/// The records of a row in the order in which they are written, each in its stored form, and the
/// digests of its files.
fn stored(row: Row) -> Value {
    let (mut records, mut media) = (Vec::new(), ImportMedia::default());
    row.into_records("sample", &mut records, &mut media)
        .unwrap();
    let records = records.iter().map(
        |record| json!({"name": record.name(), "body": STANDARD.encode(record.encode_body())}),
    );
    let media = media.brought.iter().map(|medium| {
        let bytes = crate::MediumBytes::from(medium.bytes.clone());
        json!({"block": medium.block, "part": medium.part, "sha256": bytes.sha256()})
    });
    json!({"records": records.collect::<Vec<_>>(), "media": media.collect::<Vec<_>>()})
}

/// The folders of the recorded chats: the committed ones, or those of a new recording.
fn chats() -> Vec<PathBuf> {
    let recording = std::env::var_os("THALAMUS_SEALED_SAMPLE_DIR").map(PathBuf::from);
    let committed = Path::new(env!("CARGO_MANIFEST_DIR")).join("test-vectors");
    let recorded = recording.is_some();
    let folder = recording.unwrap_or(committed);
    let sets = SETS.map(|set| std::fs::read_dir(folder.join(set)).unwrap());
    let chats = sets.into_iter().flatten().map(|chat| chat.unwrap().path());
    let chats: Vec<_> = chats.filter(|chat| chat.is_dir()).collect();
    // A recording writes Claude Code's chat to the newest set only.
    let count = if recorded { 6 } else { 7 };
    assert_eq!(chats.len(), count, "every recorded chat is there");
    chats
}

fn messages_of(chat: &Path) -> Vec<ClosedMessage> {
    let text = std::fs::read_to_string(chat.join("messages.json")).unwrap();
    let messages: Vec<Message> = serde_json::from_str(&text).unwrap();
    messages.into_iter().map(Into::into).collect()
}

#[test]
fn the_recorded_chats_give_their_recorded_rows() {
    let recording = std::env::var_os("THALAMUS_SEALED_SAMPLE_DIR").is_some();
    for chat in chats() {
        let messages = messages_of(&chat);
        let rows = encode(messages.clone(), 0).unwrap_or_else(|error| panic!("{error}"));
        let expected = messages.into_iter().map(normalize);
        let expected: Vec<_> = expected.collect::<Result<_, _>>().unwrap();
        assert_eq!(decode(&rows).unwrap(), expected);
        let rows: Vec<_> = rows.into_iter().map(stored).collect();
        let file = chat.join("rows.json");
        if recording {
            let text = serde_json::to_string_pretty(&rows).unwrap() + "\n";
            std::fs::write(file, text).unwrap();
        } else {
            let kept = std::fs::read_to_string(file).unwrap();
            let kept: Vec<Value> = serde_json::from_str(&kept).unwrap();
            assert_eq!(kept.len(), rows.len(), "{}", chat.display());
            for (at, (kept, row)) in kept.iter().zip(&rows).enumerate() {
                assert_eq!(kept, row, "{}, row {}", chat.display(), at + 1);
            }
        }
    }
}

/// Seal each recorded chat in a store of its own, with the manifest that the storage library's
/// example `sealed-archive` checks such a folder by:
///
/// ```text
/// cargo run -p broca-session-store --example sealed-archive -- check <folder>/library-check
/// ```
///
/// The manifest's rows are the ones that the converter made, not what a read gave back. The folder
/// stays only when `THALAMUS_SEALED_SAMPLE_DIR` names one.
#[tokio::test]
async fn a_folder_is_written_for_the_librarys_own_check() {
    const SECRET: [u8; 32] = [7; 32];
    let hex = |bytes: &[u8]| -> String { bytes.iter().map(|byte| format!("{byte:02x}")).collect() };
    let scratch = tempfile::tempdir().unwrap();
    let recording = std::env::var_os("THALAMUS_SEALED_SAMPLE_DIR").map(PathBuf::from);
    let folder = recording.as_deref().unwrap_or(scratch.path());
    let folder = folder.join("library-check");
    let mut archives = Vec::new();
    for chat in chats() {
        let messages = messages_of(&chat);
        let mut store = chat.file_name().unwrap().to_str().unwrap().to_owned();
        if folder.join(&store).exists() {
            // Two of the folders in [`SETS`] hold a chat of this name.
            let set = chat.parent().unwrap().file_name().unwrap();
            store = format!("{store}-{}", set.to_str().unwrap());
        }
        let name = crate::PartName {
            project_root: "/sample/project".into(),
            harness: "sample".into(),
            session: store.clone(),
        };
        let triple = json!({"project_root": name.project_root, "harness": name.harness,
            "session": name.session});
        let root = folder.join(&store);
        let keys = crate::DeploymentKey::new(1, &SECRET);
        let files = crate::Store::open(&root, keys);
        let mut writer = files.create_part(name, 1, 0).await.unwrap();
        // Two steps, divided before a message that carries no result: the second one goes on
        // after sealed history.
        let middle = (messages.len() / 2..messages.len())
            .find(|&at| messages[at].results.is_empty())
            .unwrap();
        let mut part = None;
        for step in [&messages[..middle], &messages[middle..]] {
            let ids = step.iter().map(|message| message.entry.mid.clone());
            writer.begin_step(ids.collect()).unwrap();
            writer.append_page(step.to_vec()).await.unwrap();
            part = Some(writer.seal(1_000).await.unwrap());
        }
        let part = part.unwrap();
        drop(writer);
        let read = files.open_reader(&part).await.unwrap().page(1, 512).await;
        let expected = messages.iter().cloned().map(normalize);
        let expected: Vec<_> = expected.collect::<Result<_, _>>().unwrap();
        assert_eq!(read.unwrap(), expected, "{store}");

        let rows = encode(messages, 0).unwrap();
        let rows = rows.iter().map(|row| {
            let media = row.media.iter().map(|medium| {
                json!({"block": medium.block, "part": medium.part, "bytes": hex(&medium.bytes.read().unwrap())})
            });
            json!({
                "ordinal": row.facts.ordinal, "mid": row.facts.mid,
                "role": row.message.role, "origin": row.message.origin,
                "blocks": row.message.content, "entry_facts": &*row.facts,
                "turn_facts": row.turn.as_deref(), "media": media.collect::<Vec<_>>(),
            })
        });
        let rows: Vec<_> = rows.collect();
        let address = std::fs::read_dir(root.join("objects")).unwrap().next();
        let address = address.unwrap().unwrap().file_name();
        archives.push(json!({
            "store": store, "encrypted": true, "address": address.to_str(), "triple": triple,
            "deployment_key": {"id": 1, "secret": hex(&SECRET)}, "part": part, "rows": rows,
        }));
    }
    let manifest = json!({"format": "sealed-archive-sample/1", "archives": archives});
    std::fs::write(folder.join("manifest.json"), manifest.to_string()).unwrap();
}
