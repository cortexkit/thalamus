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
}

impl ContentLocator {
    pub(crate) fn harness(&self) -> &'static str {
        match self {
            Self::Opencode { .. } => "opencode",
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

/// A message's served form under `profile`'s strip list: the stored message without the
/// members the harness adds after the fact for its own bookkeeping.
///
/// `opencode-aisdk` lists one member: OpenCode 1 adds the files a turn changed to that
/// turn's user message (`info.summary`) when the turn ends (`session/summary.ts`), and
/// never sends it to the model. Every other profile lists nothing, so any change to a
/// stored message there is refused rather than guessed at.
pub(crate) fn served_message(profile: &str, mut message: Value) -> Value {
    strip(profile, &mut message);
    message
}

/// Whether `message` carries a member `profile`'s strip list leaves out.
pub(crate) fn carries_stripped(profile: &str, message: &Value) -> bool {
    let mut copy = message.clone();
    strip(profile, &mut copy)
}

fn strip(profile: &str, message: &mut Value) -> bool {
    match profile {
        "opencode-aisdk" => {
            let info = &mut message["info"];
            info["role"] == "user"
                && info
                    .as_object_mut()
                    .is_some_and(|info| info.remove("summary").is_some())
        }
        _ => false,
    }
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
    reader: Mutex<Option<crate::opencode_rows::native::Reader>>,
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
                crate::opencode_rows::readonly_database(&self.database)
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_opencode_strip_list_leaves_out_only_a_user_messages_summary() {
        let user = json!({"info": {"id": "m1", "role": "user", "summary": {"diffs": []}}, "parts": []});
        let served = served_message("opencode-aisdk", user.clone());
        assert_eq!(served, json!({"info": {"id": "m1", "role": "user"}, "parts": []}));
        assert!(carries_stripped("opencode-aisdk", &user));
        // An assistant's summary flag is model-visible bookkeeping OpenCode set itself.
        let assistant = json!({"info": {"id": "m2", "role": "assistant", "summary": true}, "parts": []});
        assert_eq!(served_message("opencode-aisdk", assistant.clone()), assistant);
        assert!(!carries_stripped("opencode-aisdk", &assistant));
        // Other profiles strip nothing.
        assert_eq!(served_message("pi", user.clone()), user);
    }
}
