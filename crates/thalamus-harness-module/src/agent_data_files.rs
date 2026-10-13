//! Read session messages from Pi/Claude JSONL and OpenCode's own storage files.
//! The last-message checksum must come from that history: an importer-written
//! arrival marker could claim a matching copy without containing the conversation.
use cortexkit_role_agent_data::busy::BusyState;
use serde_json::Value;
use std::path::{Path, PathBuf};
use thalamus_harness::{agent_data::*, contract::HarnessIdentity};

pub struct NativeFiles {
    pub roots: Vec<PathBuf>,
}
impl NativeFiles {
    pub fn from_home() -> Self {
        let mut roots = Vec::new();
        if let Some(home) = std::env::var_os("HOME") {
            let home = PathBuf::from(home);
            roots.push(home.join(".claude/projects"));
            roots.push(home.join(".pi/agent/sessions"));
            roots.push(home.join(".local/share/opencode"));
        }
        Self { roots }
    }
}
fn files(root: &Path, depth: usize, result: &mut Vec<PathBuf>) {
    if depth == 0 || result.len() >= 10000 {
        return;
    }
    let Ok(entries) = std::fs::read_dir(root) else {
        return;
    };
    for entry in entries.flatten() {
        let Ok(kind) = entry.file_type() else {
            continue;
        };
        if kind.is_dir() {
            files(&entry.path(), depth - 1, result);
        } else if kind.is_file() {
            result.push(entry.path());
        }
    }
}
fn jsonl(path: &Path, native: &str) -> Option<Vec<HostMessage>> {
    let bytes = std::fs::read(path).ok()?;
    let mut messages = Vec::new();
    let mut pending = Vec::new();
    let mut header = false;
    for line in bytes.split_inclusive(|b| *b == b'\n') {
        pending.extend(line);
        if line.iter().all(u8::is_ascii_whitespace) {
            continue;
        }
        let row: Value = serde_json::from_slice(line).ok()?;
        if row["type"] == "session" {
            if row["id"].as_str() != Some(native) {
                return None;
            }
            header = true;
        }
        if row["sessionId"].as_str().is_some_and(|id| id != native) {
            return None;
        }
        let is_message = matches!(row["type"].as_str(), Some("user" | "assistant" | "message"));
        if is_message {
            let id = row["uuid"].as_str().or_else(|| row["id"].as_str())?;
            messages.push(HostMessage {
                id: id.into(),
                bytes: std::mem::take(&mut pending),
            });
        }
    }
    if messages.is_empty() && !header {
        None
    } else {
        Some(messages)
    }
}
fn opencode_directory(root: &Path, native: &str) -> Option<Vec<HostMessage>> {
    let mut paths = Vec::new();
    files(root, 10, &mut paths);
    let mut rows = Vec::new();
    for path in &paths {
        if path
            .parent()
            .and_then(|p| p.file_name())
            .and_then(|s| s.to_str())
            != Some(native)
            || path.extension().and_then(|s| s.to_str()) != Some("json")
        {
            continue;
        }
        let info: Value = serde_json::from_slice(&std::fs::read(path).ok()?).ok()?;
        let Some(id) = info["id"].as_str() else {
            continue;
        };
        if info["sessionID"] != native
            || !matches!(info["role"].as_str(), Some("user" | "assistant"))
        {
            continue;
        }
        let mut parts = Vec::new();
        for part in &paths {
            if part
                .parent()
                .and_then(|p| p.file_name())
                .and_then(|p| p.to_str())
                == Some(id)
                && part.extension().and_then(|s| s.to_str()) == Some("json")
            {
                parts.push(serde_json::from_slice::<Value>(&std::fs::read(part).ok()?).ok()?);
            }
        }
        parts.sort_by_key(|p| p["id"].as_str().unwrap_or_default().to_owned());
        rows.push((
            id.to_owned(),
            serde_json::json!({"info":info,"parts":parts}),
        ));
    }
    rows.sort_by(|a, b| a.0.cmp(&b.0));
    if rows.is_empty() {
        return None;
    }
    Some(
        rows.into_iter()
            .map(|(id, row)| HostMessage {
                id,
                bytes: serde_json::to_vec(&row).expect("JSON row"),
            })
            .collect(),
    )
}
impl HostReader for NativeFiles {
    fn read(&self, record: &SessionRecord, native_path: Option<&Path>) -> HostView {
        let mut candidates = Vec::new();
        if let Some(path) = native_path {
            if path.is_file() {
                candidates.push(path.to_owned());
            } else {
                files(path, 10, &mut candidates);
            }
        }
        for root in &self.roots {
            files(root, 10, &mut candidates);
        }
        candidates.sort();
        candidates.dedup();
        let mut unreadable = false;
        let messages = if record.harness == HarnessIdentity::Opencode {
            native_path
                .and_then(|p| opencode_directory(p, &record.native_id.0))
                .or_else(|| {
                    self.roots
                        .iter()
                        .find_map(|p| opencode_directory(p, &record.native_id.0))
                })
                .or_else(|| {
                    candidates
                        .iter()
                        .filter(|p| p.file_name().and_then(|n| n.to_str()) == Some("opencode.db"))
                        .find_map(|p| opencode_sqlite(p, &record.native_id.0))
                })
        } else {
            let matches: Vec<_> = candidates
                .iter()
                .filter(|p| {
                    p.extension().and_then(|s| s.to_str()) == Some("jsonl")
                        && p.file_stem().and_then(|s| s.to_str()).is_some_and(|s| {
                            s == record.native_id.0
                                || s.ends_with(&format!("_{}", record.native_id.0))
                        })
                })
                .collect();
            unreadable = !matches.is_empty();
            if matches.len() == 1 {
                jsonl(matches[0], &record.native_id.0)
            } else {
                None
            }
        };
        let busy = messages
            .as_ref()
            .and_then(|messages| messages.last())
            .and_then(|m| m.bytes.split(|b| *b == b'\n').rev().find(|b| !b.is_empty()))
            .and_then(|b| serde_json::from_slice::<Value>(b).ok())
            .is_some_and(|row| {
                row["type"] == "user"
                    || row["info"]["role"] == "user"
                    || row["message"]["role"] == "user"
                    || (row["info"]["role"] == "assistant"
                        && (row["info"]["time"]["completed"].is_null()
                            || row["info"]["finish"] == "tool-calls"))
                    || row["message"]["role"] == "toolResult"
                    || row["message"]["stopReason"] == "toolUse"
                    || row["message"]["stop_reason"] == "tool_use"
            });
        HostView {
            busy: if messages.is_none() && unreadable {
                BusyState::Unknown
            } else if busy {
                BusyState::Busy
            } else {
                BusyState::Idle
            },
            messages,
        }
    }
}

fn opencode_sqlite(path: &Path, native: &str) -> Option<Vec<HostMessage>> {
    let db =
        rusqlite::Connection::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
            .ok()?;
    let mut messages = db
        .prepare("SELECT id,data FROM message WHERE session_id=?1 ORDER BY id")
        .ok()?;
    let rows = messages
        .query_map([native], |r| {
            Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
        })
        .ok()?;
    let mut result = Vec::new();
    for row in rows {
        let (id, data) = row.ok()?;
        let mut info: Value = serde_json::from_str(&data).ok()?;
        info["id"] = serde_json::json!(id);
        info["sessionID"] = serde_json::json!(native);
        let mut parts = db
            .prepare("SELECT id,data FROM part WHERE message_id=?1 ORDER BY id")
            .ok()?;
        let rows = parts
            .query_map([&id], |r| {
                Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
            })
            .ok()?;
        let mut values = Vec::new();
        for row in rows {
            let (id, data) = row.ok()?;
            let mut part: Value = serde_json::from_str(&data).ok()?;
            part["id"] = serde_json::json!(id);
            values.push(part);
        }
        let bytes = serde_json::to_vec(&serde_json::json!({"info":info,"parts":values})).ok()?;
        result.push(HostMessage { id, bytes });
    }
    if result.is_empty() {
        None
    } else {
        Some(result)
    }
}
