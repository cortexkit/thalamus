//! Messages of an invented chat, and the store that the tests write them to.
#![allow(dead_code)] // Each test file uses some of it.

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::time::SystemTime;

use cortexkit_role_compaction::part::{Part, PartBody, ToolPart, ToolStatus};
use cortexkit_role_compaction::read::{Entry, Role};
use serde_json::{json, Map};
use sha2::{Digest, Sha256};
use thalamus_harness_archive::{
    ClosedMessage, DeploymentKey, NeutralMessage, PartName, ResultPlace, Store,
};

pub const KEY: [u8; 32] = [19; 32];

pub fn name(session: &str) -> PartName {
    PartName {
        project_root: "/imaginary".into(),
        harness: "pretend-host".into(),
        session: session.into(),
    }
}

pub fn store(root: &Path) -> Store {
    Store::open(root, DeploymentKey::new(1, &KEY))
}

pub fn row(ordinal: u64, base: u64, role: Role, parts: Vec<Part>) -> ClosedMessage {
    NeutralMessage {
        entry: Entry::new(
            ordinal,
            format!("letter-{ordinal}"),
            role,
            500 + ordinal,
            parts,
        ),
        left_out: Default::default(),
        tag_base: Some(base),
        facts: Map::new(),
        results: Vec::new(),
        results_inline: false,
        result_forms: Vec::new(),
        media: Vec::new(),
        signatures: Vec::new(),
        listed: true,
    }
}

pub fn text(ordinal: u64, tag: u64) -> ClosedMessage {
    row(
        ordinal,
        tag - 1,
        Role::User,
        vec![Part::new(
            "first-phrase",
            PartBody::Text {
                text: "hello".into(),
            },
        )
        .with_tag(tag)],
    )
}

pub fn tool(id: &str, output: &str, tag: u64) -> Part {
    Part::new(
        format!("tool-{tag}"),
        PartBody::Tool(
            ToolPart::new(id, "catalog", json!({"item": 7}), ToolStatus::Completed)
                .with_output(output)
                .with_output_bytes(output.len() as u64),
        ),
    )
    .with_tag(tag)
}

pub fn manifest(messages: &[ClosedMessage]) -> Vec<String> {
    messages
        .iter()
        .map(|message| message.entry.mid.clone())
        .collect()
}

pub fn result(ordinal: u64, base: u64, call: u64, id: &str) -> ClosedMessage {
    let mut row = row(ordinal, base, Role::User, Vec::new());
    row.results.push(ResultPlace {
        call,
        call_id: id.into(),
        index: 0,
    });
    row
}

pub fn call_facts(message: &mut ClosedMessage, pairs: &[(&str, &str)]) {
    message.facts.insert("tool_calls".into(), json!(pairs.iter().map(|(id, key)| json!({"tool_call_id": id, "call_key": key, "call_carrier": "pretend-carrier", "indeterminate": false})).collect::<Vec<_>>()));
    message.facts.insert("tool_times".into(), json!(pairs.iter().map(|(id, key)| json!({"tool_call_id": id, "call_key": key, "call_carrier": "pretend-carrier", "started_at": 401, "finished_at": 403})).collect::<Vec<_>>()));
}

pub fn snapshot(root: &Path) -> BTreeMap<PathBuf, (SystemTime, Vec<u8>)> {
    fn walk(root: &Path, path: &Path, out: &mut BTreeMap<PathBuf, (SystemTime, Vec<u8>)>) {
        for item in fs::read_dir(path).unwrap() {
            let item = item.unwrap();
            let path = item.path();
            if item.file_type().unwrap().is_dir() {
                walk(root, &path, out);
            } else {
                // Asked of the file: a folder on Windows can know an older time than its file.
                let mut stamp = fs::metadata(&path).unwrap().modified().unwrap();
                // On Windows nobody can read the file that a writer holds its lock on, and its
                // time can still change after the lock was taken.
                const LOCK_VIOLATION: i32 = 33;
                let bytes = match fs::read(&path) {
                    Err(error) if cfg!(windows) && error.raw_os_error() == Some(LOCK_VIOLATION) => {
                        stamp = SystemTime::UNIX_EPOCH;
                        Vec::new()
                    }
                    read => read.unwrap(),
                };
                let digest = Sha256::digest(bytes).to_vec();
                out.insert(path.strip_prefix(root).unwrap().to_owned(), (stamp, digest));
            }
        }
    }
    let mut out = BTreeMap::new();
    walk(root, root, &mut out);
    out
}

/// A row names its media; only a page or a media read brings their bytes.
pub fn without_bytes(message: &ClosedMessage) -> NeutralMessage {
    NeutralMessage {
        media: Vec::new(),
        ..message.clone()
    }
}
