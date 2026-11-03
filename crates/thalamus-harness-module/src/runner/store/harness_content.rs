//! Message content stays in the harness's own store. For a message its host wrote, the
//! runner keeps an index row (identity, numbering, digests, size) and reads the body
//! back from the harness when a read needs it, checking it against the digest taken
//! when the message first arrived. A body whose served form no longer has that digest is
//! refused by name, never served under the same message id.
//!
//! Each harness has one reader here, chosen by the session's recorded locator. Each
//! serializer profile has a closed strip list: members the harness adds to a stored
//! message after the fact that the model never sees, left out of the served form so
//! the harness's own bookkeeping can't change a message's served bytes.
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

/// Where one session's messages live in its harness's store.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "harness", rename_all = "snake_case", deny_unknown_fields)]
pub enum ContentLocator {
    /// An OpenCode 1 database file and the native session id inside it.
    Opencode { database: PathBuf, session: String },
    /// A Pi session's JSONL journal and the session id its header names.
    Pi { file: PathBuf, session: String },
    /// A session on the module's shared OpenCode 2 server, read through its HTTP API.
    /// `server` is that server's state folder, which names it across restarts.
    Opencode2 { session: String, server: String },
}

impl ContentLocator {
    pub(crate) fn harness(&self) -> &'static str {
        match self {
            Self::Opencode { .. } => "opencode",
            Self::Pi { .. } => "pi",
            Self::Opencode2 { .. } => crate::opencode2::HARNESS,
        }
    }

    /// Whether the harness has stored a message by the time it reports it. OpenCode
    /// writes a message's rows before its plugin sees it finished. Pi writes nothing to
    /// a new session's journal until the session's first assistant message, so a
    /// message it reports may not be on disk yet: the runner keeps such a body until
    /// the journal holds the same message.
    pub(crate) fn stored_before_report(&self) -> bool {
        match self {
            Self::Opencode { .. } | Self::Opencode2 { .. } => true,
            Self::Pi { .. } => false,
        }
    }
}

/// Reads one session's messages from its harness's store.
pub(crate) trait HarnessContent: Send + Sync {
    /// Each named message as the harness stores it, before the strip list, keyed by
    /// message id. A message the store doesn't hold is absent from the answer.
    fn messages(&self, mids: &[&str]) -> Result<HashMap<String, Value>, String>;
    /// The serializer profile whose strip list gives a message's served form.
    fn profile(&self) -> &'static str;
}

/// A message's served form under `profile`'s strip list (the contract's
/// `served_bytes::served_body` for a message ingested since the list was adopted): the
/// stored message without the members the harness adds after the fact for its own
/// bookkeeping. A profile the contract doesn't name is refused, so a session is never
/// rebuilt by the wrong rule.
pub(crate) fn served_message(profile: &str, message: &Value) -> Result<Value, String> {
    cortexkit_role_llm_runner::served_bytes::served_body(profile, message, true)
        .map_err(|error| error.to_string())
}

/// Whether `message` carries a member `profile`'s strip list leaves out.
pub(crate) fn carries_stripped(profile: &str, message: &Value) -> Result<bool, String> {
    Ok(served_message(profile, message)? != *message)
}

/// Open readers, one per session, so a read doesn't reopen the harness's database.
#[derive(Default)]
pub(crate) struct ContentSources {
    open: Mutex<HashMap<String, Arc<dyn HarnessContent>>>,
}

impl ContentSources {
    /// `session_ref`'s reader, when one is already open.
    pub(crate) fn open_reader(&self, session_ref: &str) -> Option<Arc<dyn HarnessContent>> {
        self.open
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(session_ref)
            .cloned()
    }

    /// The reader for `session_ref`, opened from `locator` the first time.
    pub(crate) fn reader(
        &self,
        session_ref: &str,
        locator: &ContentLocator,
    ) -> Result<Arc<dyn HarnessContent>, String> {
        let mut open = self.open.lock().unwrap_or_else(|p| p.into_inner());
        if let Some(reader) = open.get(session_ref) {
            return Ok(reader.clone());
        }
        let reader: Arc<dyn HarnessContent> = match locator {
            ContentLocator::Opencode { database, session } => {
                Arc::new(OpenCode::new(database.clone(), session.clone()))
            }
            ContentLocator::Pi { file, session } => Arc::new(PiJournal {
                journal: Mutex::new(thalamus_harness_pi::content::Journal::new(file, session)),
            }),
            ContentLocator::Opencode2 { session, server } => Arc::new(Opencode2 {
                session: session.clone(),
                server: server.clone(),
            }),
        };
        open.insert(session_ref.to_owned(), reader.clone());
        Ok(reader)
    }

    /// Forget `session_ref`'s reader, after its locator changed or the session ended.
    pub(crate) fn forget(&self, session_ref: &str) {
        self.open
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .remove(session_ref);
    }
}

/// OpenCode 1: messages and parts in its SQLite database, read the way OpenCode's own
/// reader builds them (`message-v2.ts`): `info` is the message row's data with `id` and
/// `sessionID`, and each part's data gains `id`, `sessionID` and `messageID`, parts in
/// id order.
struct OpenCode {
    database: PathBuf,
    session: String,
    reader: Mutex<Option<crate::host_db::Reader>>,
}

impl OpenCode {
    fn new(database: PathBuf, session: String) -> Self {
        Self {
            database,
            session,
            reader: Mutex::new(None),
        }
    }
}

/// How many message ids one query names; well under SQLite's variable limit.
const IDS_PER_QUERY: usize = 256;

impl HarnessContent for OpenCode {
    fn profile(&self) -> &'static str {
        crate::compaction::SERIALIZER_PROFILE
    }

    fn messages(&self, mids: &[&str]) -> Result<HashMap<String, Value>, String> {
        let mut out = HashMap::new();
        if mids.is_empty() {
            return Ok(out);
        }
        let mut slot = self.reader.lock().unwrap_or_else(|p| p.into_inner());
        if slot.is_none() {
            *slot = Some(
                crate::host_db::open_readonly(&self.database)
                    .map_err(|e| format!("harness store unreadable: {e}"))?,
            );
        }
        let reader = slot.as_ref().expect("opened above");
        let read = reader.read(|conn| {
            for chunk in mids.chunks(IDS_PER_QUERY) {
                let marks = vec!["?"; chunk.len()].join(",");
                let mut infos: HashMap<String, Map<String, Value>> = HashMap::new();
                let mut statement = conn.prepare(&format!(
                    "SELECT id, data FROM message WHERE session_id=? AND id IN ({marks})"
                ))?;
                let params = std::iter::once(&self.session as &dyn rusqlite::ToSql)
                    .chain(chunk.iter().map(|m| m as &dyn rusqlite::ToSql));
                let mut rows = statement.query(rusqlite::params_from_iter(params))?;
                while let Some(row) = rows.next()? {
                    let id: String = row.get(0)?;
                    let data: String = row.get(1)?;
                    let mut info: Map<String, Value> = serde_json::from_str(&data)
                        .map_err(|_| format!("message {id} is not JSON"))?;
                    info.insert("id".into(), json!(id));
                    info.insert("sessionID".into(), json!(self.session));
                    infos.insert(id, info);
                }
                let mut parts: HashMap<String, Vec<Value>> = HashMap::new();
                let mut statement = conn.prepare(&format!(
                    "SELECT message_id, id, data FROM part WHERE session_id=? AND message_id IN ({marks}) ORDER BY message_id, id"
                ))?;
                let params = std::iter::once(&self.session as &dyn rusqlite::ToSql)
                    .chain(chunk.iter().map(|m| m as &dyn rusqlite::ToSql));
                let mut rows = statement.query(rusqlite::params_from_iter(params))?;
                while let Some(row) = rows.next()? {
                    let message: String = row.get(0)?;
                    let id: String = row.get(1)?;
                    let data: String = row.get(2)?;
                    let mut part: Map<String, Value> = serde_json::from_str(&data)
                        .map_err(|_| format!("part {id} is not JSON"))?;
                    part.insert("id".into(), json!(id));
                    part.insert("sessionID".into(), json!(self.session));
                    part.insert("messageID".into(), json!(message));
                    parts.entry(message).or_default().push(Value::Object(part));
                }
                for (id, info) in infos {
                    let parts = parts.remove(&id).unwrap_or_default();
                    out.insert(id, json!({"info": info, "parts": parts}));
                }
            }
            Ok(())
        });
        if let Err(error) = read {
            // A reader that failed may hold a stale file view; reopen on the next read.
            *slot = None;
            return Err(format!("harness store unreadable: {error}"));
        }
        Ok(out)
    }
}

/// Pi: entries in the session's JSONL journal, on its active path. A read serves an
/// entry with the active path's last `context_edit` of it applied, if one exists: the
/// edit's replacement content stands in for the entry's own, and a null replacement
/// removes it. That is the body every runner serves for a Pi entry (llm-runner's
/// `serializer_profile::pi_served_body`).
struct PiJournal {
    journal: Mutex<thalamus_harness_pi::content::Journal>,
}

/// OpenCode 2: messages as the module's shared server serves them over HTTP, which decodes
/// its tables (rows, parts and stored media) the way its own readers do. Reads run on a
/// short-lived thread with its own runtime, because a store read can run on any thread.
struct Opencode2 {
    session: String,
    server: String,
}

impl HarnessContent for Opencode2 {
    fn profile(&self) -> &'static str {
        crate::compaction::OPENCODE2_SERIALIZER_PROFILE
    }

    fn messages(&self, mids: &[&str]) -> Result<HashMap<String, Value>, String> {
        if mids.is_empty() {
            return Ok(HashMap::new());
        }
        let endpoint = crate::opencode2::server_endpoint(&self.server)
            .ok_or("harness store unreadable: the OpenCode 2 server isn't running")?;
        let session = self.session.clone();
        let mids: Vec<String> = mids.iter().map(|mid| (*mid).to_owned()).collect();
        std::thread::scope(|scope| {
            scope
                .spawn(move || {
                    let runtime = tokio::runtime::Builder::new_current_thread()
                        .enable_all()
                        .build()
                        .map_err(|error| error.to_string())?;
                    runtime.block_on(async move {
                        let client = thalamus_harness_opencode::v2::Client::new(endpoint)
                            .map_err(|error| error.to_string())?;
                        let reads = mids.iter().map(|mid| client.message(&session, mid));
                        let found = futures_util::future::join_all(reads).await;
                        let mut out = HashMap::with_capacity(mids.len());
                        for (mid, found) in mids.iter().zip(found) {
                            match found {
                                Ok(Some(message)) => {
                                    out.insert(mid.clone(), message);
                                }
                                Ok(None) => {}
                                Err(error) => {
                                    return Err(format!("harness store unreadable: {error}"))
                                }
                            }
                        }
                        Ok(out)
                    })
                })
                .join()
                .map_err(|_| "harness store unreadable: the read thread failed".to_owned())?
        })
    }
}

impl HarnessContent for PiJournal {
    fn profile(&self) -> &'static str {
        crate::compaction::PI_SERIALIZER_PROFILE
    }

    fn messages(&self, mids: &[&str]) -> Result<HashMap<String, Value>, String> {
        use cortexkit_role_llm_runner::serializer_profile::{pi_served_body, PiEdit};
        let found = self
            .journal
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .entries(mids)
            .map_err(|error| format!("harness store unreadable: {error}"))?;
        let mut out = HashMap::with_capacity(found.len());
        for (id, found) in found {
            let edit = match &found.last_edit {
                None => PiEdit::None,
                Some(edit) if edit["replacement"].is_null() => PiEdit::Removed,
                Some(edit) => PiEdit::Replaced(&edit["replacement"]),
            };
            let served = pi_served_body(&found.entry, edit)
                .map_err(|error| format!("Pi entry {id} unreadable: {error}"))?;
            out.insert(id, served);
        }
        Ok(out)
    }
}

#[cfg(test)]
/// A stand-in OpenCode 1 database holding `messages` for native session `session`,
/// in OpenCode's layout: a message row's data without `id` and `sessionID`, a part
/// row's data without `id`, `sessionID` and `messageID`. The connection stays open
/// (and the database in WAL mode) so a test can change rows the way the host does.
pub(crate) fn test_database(
    dir: &std::path::Path,
    session: &str,
    messages: &[Value],
) -> (std::path::PathBuf, rusqlite::Connection) {
    let path = dir.join("opencode.db");
    let conn = rusqlite::Connection::open(&path).unwrap();
    conn.execute_batch(
        "PRAGMA journal_mode=WAL;
         CREATE TABLE session(id TEXT PRIMARY KEY);
         CREATE TABLE message(id TEXT PRIMARY KEY, session_id TEXT NOT NULL, time_created INTEGER NOT NULL, data TEXT NOT NULL);
         CREATE TABLE part(id TEXT PRIMARY KEY, message_id TEXT NOT NULL, session_id TEXT NOT NULL, data TEXT NOT NULL);",
    )
    .unwrap();
    conn.execute("INSERT INTO session VALUES (?1)", [session])
        .unwrap();
    for message in messages {
        let mut info = message["info"].clone();
        let id = info["id"].as_str().unwrap().to_owned();
        info.as_object_mut().unwrap().remove("id");
        info.as_object_mut().unwrap().remove("sessionID");
        conn.execute(
            "INSERT INTO message VALUES (?1,?2,1,?3)",
            rusqlite::params![id, session, info.to_string()],
        )
        .unwrap();
        for part in message["parts"].as_array().unwrap() {
            let mut data = part.clone();
            let part_id = data["id"].as_str().unwrap().to_owned();
            for key in ["id", "sessionID", "messageID"] {
                data.as_object_mut().unwrap().remove(key);
            }
            conn.execute(
                "INSERT INTO part VALUES (?1,?2,?3,?4)",
                rusqlite::params![part_id, id, session, data.to_string()],
            )
            .unwrap();
        }
    }
    (path, conn)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_opencode_strip_list_leaves_out_only_a_user_messages_summary() {
        let user =
            json!({"info": {"id": "m1", "role": "user", "summary": {"diffs": []}}, "parts": []});
        let served = served_message("opencode-aisdk", &user).unwrap();
        assert_eq!(
            served,
            json!({"info": {"id": "m1", "role": "user"}, "parts": []})
        );
        assert!(carries_stripped("opencode-aisdk", &user).unwrap());
        // An assistant's summary flag is model-visible bookkeeping OpenCode set itself.
        let assistant =
            json!({"info": {"id": "m2", "role": "assistant", "summary": true}, "parts": []});
        assert_eq!(
            served_message("opencode-aisdk", &assistant).unwrap(),
            assistant
        );
        assert!(!carries_stripped("opencode-aisdk", &assistant).unwrap());
        // Other profiles strip nothing, and a profile the contract doesn't name is refused.
        assert_eq!(served_message("pi", &user).unwrap(), user);
        assert!(served_message("unknown-profile", &user).is_err());
    }

    /// A Pi session's entries come back from its journal as the contract serves them:
    /// unedited entries exactly as stored, an edited one under the active path's last edit.
    #[test]
    fn pi_entries_are_read_from_the_journal_under_their_last_edit() {
        use std::io::Write;
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("session.jsonl");
        let user = json!({"type":"message","id":"u","parentId":null,"timestamp":"2026-10-31T10:00:00.000Z",
            "message":{"role":"user","content":[{"type":"text","text":"hello"}]}});
        let reply = json!({"type":"message","id":"a","parentId":"u","timestamp":"2026-10-31T10:00:01.000Z",
            "message":{"role":"assistant","content":[{"type":"text","text":"hi"}],"stopReason":"stop"}});
        let edit = json!({"type":"context_edit","id":"e","parentId":"a","targetId":"u",
            "replacement":{"content":[{"type":"text","text":"edited"}]}});
        let mut out = std::fs::File::create(&file).unwrap();
        for line in [
            json!({"type":"session","version":3,"id":"pi-1","cwd":"/p"}),
            user.clone(),
            reply.clone(),
            edit,
        ] {
            writeln!(out, "{line}").unwrap();
        }
        let locator = ContentLocator::Pi {
            file,
            session: "pi-1".into(),
        };
        assert!(!locator.stored_before_report());
        let reader = ContentSources::default().reader("ref", &locator).unwrap();
        assert_eq!(reader.profile(), "pi");
        let found = reader.messages(&["u", "a", "absent"]).unwrap();
        assert_eq!(found["a"], reply, "an unedited entry is served as stored");
        let mut edited = user;
        edited["message"]["content"] = json!([{"type":"text","text":"edited"}]);
        assert_eq!(found["u"], edited);
        assert!(!found.contains_key("absent"));
    }
}
