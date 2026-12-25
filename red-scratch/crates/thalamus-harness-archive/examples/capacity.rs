//! Disposable capacity probe: run with `cargo run --release -p thalamus-harness-archive --example capacity`.

use std::fs;
use std::path::Path;
use std::time::Instant;

use cortexkit_role_compaction::part::{Part, PartBody, ToolPart, ToolStatus};
use cortexkit_role_compaction::read::{Entry, Role};
use serde_json::{json, Map};
use thalamus_harness_archive::{
    ClosedMessage, DeploymentKey, NeutralMessage, PartName, ResultPlace, Store,
};

const TOTAL: u64 = 200_000;
const CALL: u64 = 100_001;
/// How many messages are sealed together, and written together unless the second argument says
/// fewer. The harness runner uses this number; `capacity <step> <page>` tries two others.
const STEP: usize = 4_096;

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path(), DeploymentKey::new(1, &[19; 32]));
    let start = Instant::now();
    let mut writer = store
        .create_part(
            PartName {
                project_root: "/imaginary".into(),
                harness: "pretend-host".into(),
                session: "capacity".into(),
            },
            1,
            0,
        )
        .await
        .unwrap();
    let mut part = None;
    let mut sizes = std::env::args().skip(1).map(|size| size.parse().unwrap());
    let step_size: usize = sizes.next().unwrap_or(STEP);
    let page: usize = sizes.next().unwrap_or(step_size);
    for first in (1..=TOTAL).step_by(step_size) {
        let last = TOTAL.min(first + step_size as u64 - 1);
        let step = Instant::now();
        writer
            .begin_step((first..=last).map(mid).collect())
            .unwrap();
        for from in (first..=last).step_by(page) {
            let through = last.min(from + page as u64 - 1);
            writer
                .append_page((from..=through).map(row).collect())
                .await
                .unwrap();
        }
        let seal = Instant::now();
        part = Some(writer.seal(5_000 + last).await.unwrap());
        println!(
            "step {first}–{last}: {:?}, seal {:?}, {}",
            step.elapsed(),
            seal.elapsed(),
            peak_rss()
        );
        if (first..=last).contains(&100_000) {
            let (maps, bytes) = id_maps(dir.path());
            println!("at {last} messages: {maps} id maps, {bytes} bytes");
        }
    }
    drop(writer);
    println!("fill: {:?}, {} bytes", start.elapsed(), size(dir.path()));
    let start = Instant::now();
    let reader = store.open_reader(&part.unwrap()).await.unwrap();
    println!("open: {:?}, {}", start.elapsed(), peak_rss());
    for first in [1, 100_001, 199_901] {
        let start = Instant::now();
        let page = reader.page(first, 100).await.unwrap();
        assert_eq!(page.len(), 100);
        assert_eq!(page[0].entry.ordinal, first);
        assert_eq!(page[99].entry.ordinal, first + 99);
        println!("page at {first}: {:?}", start.elapsed());
    }
    let start = Instant::now();
    assert_eq!(
        reader
            .row_by_id(&mid(199_921))
            .await
            .unwrap()
            .unwrap()
            .closed
            .entry
            .ordinal,
        199_921
    );
    println!("id lookup: {:?}", start.elapsed());
    let start = Instant::now();
    assert_eq!(
        reader
            .row_by_call_key("thalamus-harness", "one-call")
            .await
            .unwrap()
            .unwrap()
            .closed
            .entry
            .ordinal,
        CALL
    );
    println!("call-key lookup: {:?}", start.elapsed());
}

fn mid(ordinal: u64) -> String {
    format!("message-{ordinal:032}")
}

fn row(ordinal: u64) -> ClosedMessage {
    let mut facts = Map::new();
    let mut results = Vec::new();
    let (role, parts) = match ordinal {
        CALL => {
            facts.insert(
                "tool_calls".into(),
                json!([{"tool_call_id": "a", "call_key": "one-call", "indeterminate": false}]),
            );
            facts.insert(
                "tool_times".into(),
                json!([{"tool_call_id": "a", "call_key": "one-call"}]),
            );
            let tool = ToolPart::new("a", "catalog", json!({}), ToolStatus::Completed)
                .with_output("ok")
                .with_output_bytes(2);
            (
                Role::Assistant,
                vec![Part::new("call", PartBody::Tool(tool)).with_tag(ordinal)],
            )
        }
        n if n == CALL + 1 => {
            results.push(ResultPlace {
                call: CALL,
                call_id: "a".into(),
                index: 0,
            });
            (Role::User, Vec::new())
        }
        _ => (
            Role::User,
            vec![Part::new(
                "text",
                PartBody::Text {
                    text: "A tiny archived message.".into(),
                },
            )
            .with_tag(ordinal)],
        ),
    };
    NeutralMessage {
        entry: Entry::new(ordinal, mid(ordinal), role, 500 + ordinal, parts),
        left_out: Default::default(),
        tag_base: Some(ordinal - 1),
        facts,
        results,
        results_inline: false,
        result_forms: Vec::new(),
        media: Vec::new(),
        signatures: Vec::new(),
        listed: true,
    }
}

/// How many id maps the files hold, and their bytes together.
fn id_maps(path: &Path) -> (u64, u64) {
    let mut found = (0, 0);
    for item in fs::read_dir(path).unwrap() {
        let path = item.unwrap().path();
        if path.is_dir() {
            let (maps, bytes) = id_maps(&path);
            found = (found.0 + maps, found.1 + bytes);
        } else if path.to_string_lossy().ends_with("-imported-ids") {
            found = (found.0 + 1, found.1 + size(&path));
        }
    }
    found
}

fn size(path: &Path) -> u64 {
    let metadata = fs::metadata(path).unwrap();
    if metadata.is_file() {
        return metadata.len();
    }
    fs::read_dir(path)
        .unwrap()
        .map(|item| size(&item.unwrap().path()))
        .sum()
}

fn peak_rss() -> String {
    fs::read_to_string("/proc/self/status")
        .ok()
        .and_then(|status| {
            status
                .lines()
                .find(|line| line.starts_with("VmHWM:"))
                .map(str::to_owned)
        })
        .unwrap_or_else(|| "peak RSS unavailable".into())
}
