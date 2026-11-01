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
}

impl ContentLocator {
    pub(crate) fn harness(&self) -> &'static str {
        match self {
            Self::Opencode { .. } => "opencode",
            Self::Pi { .. } => "pi",
        }
    }

    /// Whether the harness has stored a message by the time it reports it. OpenCode
    /// writes a message's rows before its plugin sees it finished. Pi writes nothing to
    /// a new session's journal until the session's first assistant message, so a
    /// message it reports may not be on disk yet: the runner keeps such a body until
    /// the journal holds the same message.
    pub(crate) fn stored_before_report(&self) -> bool {
        match self {
            Self::Opencode { .. } => true,
            Self::Pi { .. } => false,
        }
    }
}

/// One message of a session's history before the runner's window, as the harness
/// stores it, with the harness's own cursor for its position.
pub(crate) struct NativeRow {
    pub value: Value,
    /// Opaque to the runner: only the same harness reader interprets it.
    pub cursor: String,
}

/// History rows oldest first, and whether more lie beyond them in the read's direction.
pub(crate) struct NativeRows {
    pub rows: Vec<NativeRow>,
    pub more: bool,
}

#[derive(Debug)]
pub(crate) enum NativeHistoryError {
    /// This harness's reader pages history some other way.
    Unsupported,
    /// The cursor names a position the harness no longer has, such as after a rewrite.
    CursorExpired,
    /// A forward read would have walked past its bound.
    TooFar,
    Unreadable(String),
}

/// How far back a forward read may walk from the window to its anchor, in messages.
pub(crate) const NATIVE_SEEK_ENTRIES: usize = 20_000;

/// Reads one session's messages from its harness's store.
pub(crate) trait HarnessContent: Send + Sync {
    /// Each named message as the harness stores it, before the strip list, keyed by
    /// message id. A message the store doesn't hold is absent from the answer.
    fn messages(&self, mids: &[&str]) -> Result<HashMap<String, Value>, String>;
    /// The serializer profile whose strip list gives a message's served form.
    fn profile(&self) -> &'static str;
    /// Up to `limit` history messages before `before` (a cursor this reader gave), or
    /// before the window's first message `window_first` when `before` is absent, or
    /// ending at the session's newest message when the session has no window yet.
    /// Rows are as the harness stores them, oldest first.
    fn history_before(
        &self,
        _window_first: Option<&str>,
        _before: Option<&str>,
        _limit: usize,
    ) -> Result<NativeRows, NativeHistoryError> {
        Err(NativeHistoryError::Unsupported)
    }
    /// Up to `limit` history messages after the one at `after` (and that one too when
    /// `inclusive`), stopping before the window's first message, or at the session's
    /// newest message when it has no window. Oldest first.
    fn history_after(
        &self,
        _window_first: Option<&str>,
        _after: &str,
        _inclusive: bool,
        _limit: usize,
    ) -> Result<NativeRows, NativeHistoryError> {
        Err(NativeHistoryError::Unsupported)
    }
    /// `mid` with its cursor, when it is on the session's history at or before the
    /// window's first message (or its newest message, without a window).
    fn history_point(
        &self,
        _window_first: Option<&str>,
        _mid: &str,
    ) -> Result<Option<NativeRow>, NativeHistoryError> {
        Err(NativeHistoryError::Unsupported)
    }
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
                file: file.clone(),
                session: session.clone(),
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

/// Pi: entries in the session's JSONL journal, on its active path. A read serves an
/// entry with the active path's last `context_edit` of it applied, if one exists: the
/// edit's replacement content stands in for the entry's own, and a null replacement
/// removes it. That is the body every runner serves for a Pi entry (llm-runner's
/// `serializer_profile::pi_served_body`).
struct PiJournal {
    journal: Mutex<thalamus_harness_pi::content::Journal>,
    file: PathBuf,
    session: String,
}

impl PiJournal {
    /// History follows the active path back from the window's first entry, or from Pi's
    /// leaf when the session has no window. Rows are raw journal entries: an edit Pi
    /// applies to what the model sees doesn't change what the person wrote.
    fn history<T>(
        &self,
        read: impl FnOnce(
            &mut thalamus_harness_pi::history::HistoryReader,
        ) -> Result<T, thalamus_harness_pi::history::Error>,
    ) -> Result<T, NativeHistoryError> {
        use thalamus_harness_pi::history::{Error, HistoryReader};
        let result =
            HistoryReader::open(&self.file, &self.session).and_then(|mut reader| read(&mut reader));
        result.map_err(|error| match error {
            Error::CursorExpired => NativeHistoryError::CursorExpired,
            Error::TooFar => NativeHistoryError::TooFar,
            other => NativeHistoryError::Unreadable(other.to_string()),
        })
    }
}

fn pi_rows(page: thalamus_harness_pi::history::Page) -> Result<NativeRows, NativeHistoryError> {
    let rows = page
        .entries
        .into_iter()
        .map(pi_row)
        .collect::<Result<Vec<_>, _>>()?;
    Ok(NativeRows {
        rows,
        more: page.more,
    })
}

fn pi_row(entry: thalamus_harness_pi::history::Entry) -> Result<NativeRow, NativeHistoryError> {
    let unreadable = |_| NativeHistoryError::Unreadable("Pi history entry unreadable".into());
    Ok(NativeRow {
        value: serde_json::from_str(entry.raw.get()).map_err(unreadable)?,
        cursor: serde_json::to_string(&entry.cursor).map_err(unreadable)?,
    })
}

fn pi_cursor(text: &str) -> Result<thalamus_harness_pi::history::Cursor, NativeHistoryError> {
    serde_json::from_str(text).map_err(|_| NativeHistoryError::CursorExpired)
}

impl HarnessContent for PiJournal {
    fn profile(&self) -> &'static str {
        crate::compaction::PI_SERIALIZER_PROFILE
    }

    fn history_before(
        &self,
        window_first: Option<&str>,
        before: Option<&str>,
        limit: usize,
    ) -> Result<NativeRows, NativeHistoryError> {
        use thalamus_harness_pi::history::Error;
        let before = before.map(pi_cursor).transpose()?;
        let page = self.history(|reader| match (&before, window_first) {
            (Some(before), _) => reader.page(before, limit),
            (None, Some(first)) => {
                let first = reader.cursor(first)?.ok_or(Error::CursorExpired)?;
                reader.page(&first, limit)
            }
            (None, None) => match reader.leaf()? {
                Some(leaf) => reader.page_through(&leaf, limit),
                None => Ok(thalamus_harness_pi::history::Page {
                    entries: vec![],
                    more: false,
                }),
            },
        })?;
        pi_rows(page)
    }

    fn history_after(
        &self,
        window_first: Option<&str>,
        after: &str,
        inclusive: bool,
        limit: usize,
    ) -> Result<NativeRows, NativeHistoryError> {
        use thalamus_harness_pi::history::Error;
        let after = pi_cursor(after)?;
        let page = self.history(|reader| {
            let (end, include_end) = match window_first {
                Some(first) => (reader.cursor(first)?.ok_or(Error::CursorExpired)?, false),
                None => (reader.leaf()?.ok_or(Error::CursorExpired)?, true),
            };
            reader.after(
                &end,
                include_end,
                &after,
                inclusive,
                limit,
                NATIVE_SEEK_ENTRIES,
            )
        })?;
        pi_rows(page)
    }

    fn history_point(
        &self,
        window_first: Option<&str>,
        mid: &str,
    ) -> Result<Option<NativeRow>, NativeHistoryError> {
        let entry = self.history(|reader| {
            let anchor = match window_first {
                Some(first) => reader.cursor(first)?,
                None => reader.leaf()?,
            };
            match anchor {
                Some(anchor) => reader.message(&anchor, mid),
                None => Ok(None),
            }
        })?;
        entry.map(pi_row).transpose()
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

    /// History before the window, read from a real Pi 1.4.0 journal: the active path back
    /// from the window's first entry, past a context edit and a compaction, skipping the
    /// abandoned branch and control entries, under cursors the same reader resumes from.
    #[test]
    fn pi_history_pages_a_recorded_journal_along_its_active_path() {
        let file = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("src/runner/fixtures/pi/pi-1.4.0.jsonl");
        let locator = ContentLocator::Pi {
            file,
            session: "00000000-0000-4000-8000-000000000001".into(),
        };
        let reader = ContentSources::default().reader("ref", &locator).unwrap();
        let ids = |rows: &NativeRows| -> Vec<String> {
            rows.rows
                .iter()
                .map(|row| row.value["id"].as_str().unwrap().to_owned())
                .collect()
        };
        let newest = reader.history_before(Some("entry-022"), None, 4).unwrap();
        assert_eq!(
            ids(&newest),
            ["entry-016", "entry-017", "entry-018", "entry-019"]
        );
        assert!(newest.more);
        let older = reader
            .history_before(Some("entry-022"), Some(&newest.rows[0].cursor), 4)
            .unwrap();
        assert_eq!(ids(&older), ["entry-003", "entry-004", "entry-005"]);
        assert!(!older.more);
        let forward = reader
            .history_after(Some("entry-022"), &older.rows[2].cursor, false, 10)
            .unwrap();
        assert_eq!(
            ids(&forward),
            ["entry-016", "entry-017", "entry-018", "entry-019"]
        );
        assert!(!forward.more);
        assert!(
            reader
                .history_point(Some("entry-022"), "entry-009")
                .unwrap()
                .is_none(),
            "the abandoned branch"
        );
        assert!(
            reader
                .history_point(Some("entry-022"), "entry-020")
                .unwrap()
                .is_none(),
            "a context edit"
        );
        let point = reader
            .history_point(Some("entry-022"), "entry-017")
            .unwrap()
            .unwrap();
        assert_eq!(point.value["id"], "entry-017");
        // No window yet: the whole path through Pi's leaf, whose own label entry is control.
        let whole = reader.history_before(None, None, 20).unwrap();
        assert_eq!(
            ids(&whole),
            [
                "entry-003",
                "entry-004",
                "entry-005",
                "entry-016",
                "entry-017",
                "entry-018",
                "entry-019",
                "entry-022",
                "entry-023"
            ]
        );
    }
}
