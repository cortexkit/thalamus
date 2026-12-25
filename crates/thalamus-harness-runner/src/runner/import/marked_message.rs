//! A message of the person's that the Magic Context plugin of OpenCode 1 had marked.
//!
//! The plugin put a part of type `compaction` beside the text of one of the person's own
//! messages. When OpenCode 2 converts the store, it takes the whole message for a compaction
//! and stores only the plugin's summary under the message's id. Older releases of the plugin
//! wrote a summary without the time it was completed. OpenCode takes that for a compaction
//! that failed, and stores nothing at all, neither the message nor the summary ([`lost`]).
//! The person's words stay in OpenCode 1's own tables, `message` and `part`, which the
//! converted store keeps. This makes the message again from there, as OpenCode 2.6.7 writes
//! one that has no such part.
//!
//! OpenCode writes a second message, with an id of its own, for text that OpenCode 1 had added
//! to the person's. No such message is made here: nobody would find its id in the store.

use super::list::opencode1::has;
use base64::{
    alphabet,
    engine::{general_purpose::STANDARD, DecodePaddingMode, GeneralPurpose, GeneralPurposeConfig},
    Engine,
};
use rusqlite::{Connection, OptionalExtension};
use serde::{Deserialize, Serialize};
use serde_json::{Number, Value};
use std::collections::HashMap;

/// How the summary begins that the plugin wrote for its marker.
pub(super) const SUMMARY: &str = "[Compacted by magic-context";

/// The `+` keeps SQLite to the index on the message: the one on the chat would read all parts
/// of the chat.
const PARTS: &str = "SELECT id, data FROM part
    WHERE message_id=?1 AND +session_id=?2 AND typeof(data)='text'";

/// Whether the store has the tables that OpenCode 1 kept its messages in.
pub(super) fn has_old_tables(conn: &Connection) -> rusqlite::Result<bool> {
    Ok(has(conn, "table", "message")? && has(conn, "table", "part")?)
}

/// The `data` of the person's message that OpenCode 2 turned into the compaction `id` with
/// `compaction` as its data. `None` for every other compaction, and when nothing of the
/// person's is left. The store has [the old tables](has_old_tables).
pub(super) fn original(
    conn: &Connection,
    session: &str,
    id: &str,
    compaction: &str,
) -> rusqlite::Result<Option<String>> {
    let marker = serde_json::from_str::<Value>(compaction).is_ok_and(|row| {
        row["summary"]
            .as_str()
            .is_some_and(|summary| summary.starts_with(SUMMARY))
    });
    if !marker {
        return Ok(None);
    }
    persons(conn, session, id)
}

/// The person's message `id`, if it holds anything of theirs.
fn persons(conn: &Connection, session: &str, id: &str) -> rusqlite::Result<Option<String>> {
    let message = read(conn, session, id)?
        .filter(|message| !message.text.trim().is_empty() || !message.files.is_empty());
    message
        .map(|message| serde_json::to_string(&message))
        .transpose()
        .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))
}

/// A marked message of the person's that OpenCode 2 stored nothing of.
pub(super) struct Lost {
    pub(super) id: String,
    /// The `data` of its row, had OpenCode 2 written one.
    pub(super) data: String,
    /// The `seq` of the row that it stood before. `None` when it was the newest message.
    pub(super) before: Option<i64>,
}

/// The messages of OpenCode 1 that have no row in the converted store.
const UNCONVERTED: &str = "
    SELECT old.id, old.time_created, old.data FROM message AS old
    WHERE old.session_id=?1 AND typeof(old.data)='text' AND NOT EXISTS (
        SELECT 1 FROM session_message AS row WHERE row.id=old.id AND row.session_id=?1)";

/// The chat's marked messages that OpenCode 2 stored nothing of, oldest first. The store has
/// [the old tables](has_old_tables). This looks at every message of OpenCode 1, but reads only
/// the ones without a row.
pub(super) fn lost(conn: &Connection, session: &str) -> rusqlite::Result<Vec<Lost>> {
    let mut unconverted: Vec<Old> = conn
        .prepare_cached(UNCONVERTED)?
        .query_map([session], |row| {
            Ok(Old {
                id: row.get(0)?,
                created: row.get(1)?,
                data: serde_json::from_str(&row.get::<_, String>(2)?).unwrap_or(Value::Null),
            })
        })?
        .collect::<rusqlite::Result<_>>()?;
    unconverted.sort_by_cached_key(Old::place);
    // OpenCode takes the oldest summary of a message for the one of its compaction.
    let mut summaries: HashMap<&str, &str> = HashMap::new();
    for old in &unconverted {
        if old.data["role"] == "assistant" && old.data["summary"] == true {
            if let Some(of) = old.data["parentID"].as_str() {
                summaries.entry(of).or_insert(&old.id);
            }
        }
    }
    let mut marked = Vec::new();
    for old in unconverted.iter().filter(|old| old.data["role"] == "user") {
        if let Some(&summary) = summaries.get(old.id.as_str()) {
            if is_marked(conn, session, &old.id, summary)? {
                marked.push((old, summary));
            }
        }
    }
    let mut found = Vec::new();
    for &(old, _) in &marked {
        let others = |other: &&Old| {
            !marked
                .iter()
                .any(|(old, summary)| old.id == other.id || *summary == other.id)
        };
        let later_ones_gone = unconverted
            .iter()
            .filter(|other| other.created > old.created)
            .any(|other| others(&other));
        if later_ones_gone && !a_later_one_is_there(conn, session, old.created)? {
            // The person took back this part of the chat in OpenCode 2.
            continue;
        }
        if let Some(data) = persons(conn, session, &old.id)? {
            found.push(Lost {
                before: row_after(conn, session, old)?,
                id: old.id.clone(),
                data,
            });
        }
    }
    Ok(found)
}

/// A message in OpenCode 1's table.
struct Old {
    id: String,
    created: i64,
    data: Value,
}

impl Old {
    /// Its place in the order in which OpenCode converts the messages of a chat.
    fn place(&self) -> impl Ord {
        (self.created, order(&self.id))
    }
}

/// Whether the person's message `id` has the plugin's marker, whose summary is `summary`.
fn is_marked(conn: &Connection, session: &str, id: &str, summary: &str) -> rusqlite::Result<bool> {
    let parts = |message: &str| -> rusqlite::Result<Vec<Value>> {
        let mut parts = conn
            .prepare_cached(PARTS)?
            .query_map([message, session], |row| Ok((row.get(0)?, row.get(1)?)))?
            .collect::<rusqlite::Result<Vec<(String, String)>>>()?;
        parts.sort_by_cached_key(|(id, _)| order(id));
        let parsed = parts
            .iter()
            .map(|(_, data)| serde_json::from_str(data).unwrap_or(Value::Null));
        Ok(parsed.collect())
    };
    if !parts(id)?.iter().any(|part| part["type"] == "compaction") {
        return Ok(false);
    }
    let summary = parts(summary)?;
    let text = summary
        .iter()
        .filter(|part| part["type"] == "text")
        .filter_map(|part| part["text"].as_str())
        .find(|text| !text.is_empty());
    Ok(text.is_some_and(|text| text.starts_with(SUMMARY)))
}

/// Whether a message of OpenCode 1 that is newer than `created` has a row.
fn a_later_one_is_there(conn: &Connection, session: &str, created: i64) -> rusqlite::Result<bool> {
    conn.prepare_cached(
        "SELECT EXISTS(SELECT 1 FROM message AS old CROSS JOIN session_message AS row
            ON row.id=old.id AND row.session_id=old.session_id
         WHERE old.session_id=?1 AND old.time_created>?2)",
    )?
    .query_row((session, created), |row| row.get(0))
}

/// The `seq` of the first row that OpenCode would have put after `old`.
fn row_after(conn: &Connection, session: &str, old: &Old) -> rusqlite::Result<Option<i64>> {
    let mut rows = conn.prepare_cached(
        "SELECT id, time_created, seq FROM session_message
         WHERE session_id=?1 AND time_created>=?2 ORDER BY time_created, seq",
    )?;
    let mut rows = rows.query((session, old.created))?;
    while let Some(row) = rows.next()? {
        let id: String = row.get(0)?;
        if (row.get::<_, i64>(1)?, order(&id)) > (old.created, order(&old.id)) {
            return row.get(2).map(Some);
        }
    }
    Ok(None)
}

/// What OpenCode 2 stores for the person's message `id`, for a test that compares the two.
#[cfg(any(test, feature = "test-seams"))]
pub fn ordinary_for_test(conn: &Connection, session: &str, id: &str) -> Option<String> {
    let message = read(conn, session, id).unwrap()?;
    Some(serde_json::to_string(&message).unwrap())
}

fn read(conn: &Connection, session: &str, id: &str) -> rusqlite::Result<Option<Message>> {
    let row: Option<(i64, String)> = conn
        .prepare_cached(
            "SELECT time_created, data FROM message
             WHERE id=?1 AND session_id=?2 AND typeof(data)='text'",
        )?
        .query_row([id, session], |row| Ok((row.get(0)?, row.get(1)?)))
        .optional()?;
    let Some((created, data)) = row else {
        return Ok(None);
    };
    if !serde_json::from_str::<Value>(&data).is_ok_and(|message| message["role"] == "user") {
        return Ok(None);
    }
    let parts = conn
        .prepare_cached(PARTS)?
        .query_map([id, session], |row| Ok((row.get(0)?, row.get(1)?)))?
        .collect::<rusqlite::Result<_>>()?;
    Ok(message(created, parts))
}

/// The members stand in the order in which OpenCode writes them.
#[derive(Serialize)]
struct Message {
    text: String,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    files: Vec<File>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    agents: Vec<Agent>,
    time: Time,
}

#[derive(Serialize)]
struct Time {
    created: i64,
}

#[derive(Serialize)]
struct File {
    data: String,
    mime: String,
    source: Origin,
    #[serde(skip_serializing_if = "Option::is_none")]
    name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    mention: Option<Mention>,
}

#[derive(Serialize)]
#[serde(tag = "type", rename_all = "lowercase")]
enum Origin {
    Inline,
    Uri { uri: String },
}

#[derive(Serialize)]
struct Agent {
    name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    mention: Option<Mention>,
}

#[derive(Serialize)]
struct Mention {
    text: String,
    start: Number,
    end: Number,
}

/// The parts of OpenCode 1 that a message of the person's is made of.
#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "lowercase")]
enum Part {
    Text {
        text: String,
        synthetic: Option<bool>,
        ignored: Option<bool>,
    },
    File {
        mime: String,
        filename: Option<String>,
        url: String,
        source: Option<FileSource>,
    },
    Agent {
        name: String,
        source: Option<Quoted>,
    },
    #[serde(other)]
    Other,
}

#[derive(Deserialize)]
struct FileSource {
    text: Quoted,
    #[serde(flatten)]
    origin: SourceKind,
}

#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "lowercase")]
enum SourceKind {
    Resource { uri: String },
    File,
    Symbol,
}

/// The words of the message's text that stand for a file or an agent.
#[derive(Deserialize)]
struct Quoted {
    value: String,
    start: Number,
    end: Number,
}

impl From<Quoted> for Mention {
    fn from(quoted: Quoted) -> Self {
        Self {
            text: quoted.value,
            start: quoted.start,
            end: quoted.end,
        }
    }
}

/// OpenCode leaves out a part whose members it can't read. `None` when a part isn't JSON that
/// can be read here, or when the address of a file can't be decoded, with which OpenCode
/// doesn't convert a store at all.
fn message(created: i64, mut parts: Vec<(String, String)>) -> Option<Message> {
    parts.sort_by_cached_key(|(id, _)| order(id));
    let (mut texts, mut files, mut agents) = (Vec::new(), Vec::new(), Vec::new());
    for (_, data) in parts {
        match serde_json::from_value(serde_json::from_str(&data).ok()?) {
            Ok(Part::Text {
                text,
                synthetic: None | Some(false),
                ignored: None | Some(false),
            }) => texts.push(text),
            Ok(Part::File {
                mime,
                filename,
                url,
                source,
            }) => {
                let (origin, mention) = match source {
                    Some(FileSource { text, origin }) => (Some(origin), Some(text.into())),
                    None => (None, None),
                };
                let uri = match origin {
                    Some(SourceKind::Resource { uri }) => Some(uri),
                    _ => None,
                };
                let Some(address) = url.strip_prefix("data:") else {
                    // OpenCode 2 keeps no file that lies elsewhere, and says so in the text.
                    let name = filename.or(uri).unwrap_or(url);
                    texts.push(format!(
                        "[Attachment unavailable after migration: {name} ({mime})]"
                    ));
                    continue;
                };
                let Some((head, body)) = address.split_once(',') else {
                    continue;
                };
                let data = if head.ends_with(";base64") {
                    base64_again(body)
                } else {
                    STANDARD.encode(percent_decoded(body)?)
                };
                files.push(File {
                    data,
                    mime,
                    source: uri.map_or(Origin::Inline, |uri| Origin::Uri { uri }),
                    name: filename.filter(|name| !name.is_empty()),
                    mention,
                });
            }
            Ok(Part::Agent { name, source }) => agents.push(Agent {
                name,
                mention: source.map(Mention::from),
            }),
            _ => {}
        }
    }
    Some(Message {
        text: texts.join("\n\n"),
        files,
        agents,
        time: Time { created },
    })
}

/// The bytes of `text` in the one form that OpenCode stores. Like its own decoder, this takes
/// the letters of the form for addresses, a missing end, and line breaks within.
fn base64_again(text: &str) -> String {
    let mut letters: Vec<u8> = text
        .bytes()
        .filter_map(|byte| match byte {
            b'-' => Some(b'+'),
            b'_' => Some(b'/'),
            b'+' | b'/' => Some(byte),
            _ => byte.is_ascii_alphanumeric().then_some(byte),
        })
        .collect();
    if letters.len() % 4 == 1 {
        letters.pop();
    }
    let lenient = GeneralPurpose::new(
        &alphabet::STANDARD,
        GeneralPurposeConfig::new()
            .with_decode_padding_mode(DecodePaddingMode::Indifferent)
            .with_decode_allow_trailing_bits(true),
    );
    STANDARD.encode(lenient.decode(letters).unwrap_or_default())
}

/// JavaScript's `decodeURIComponent`: `None` where that throws.
fn percent_decoded(text: &str) -> Option<String> {
    let mut bytes = Vec::with_capacity(text.len());
    let mut rest = text.bytes();
    while let Some(byte) = rest.next() {
        bytes.push(if byte == b'%' {
            let mut digit = || char::from(rest.next()?).to_digit(16);
            (digit()? * 16 + digit()?) as u8
        } else {
            byte
        });
    }
    String::from_utf8(bytes).ok()
}

/// The place of a part's id in the order of JavaScript's `localeCompare`, by which OpenCode
/// sorts them: digits before letters, and a small letter differs from its capital only where
/// two ids are the same otherwise.
fn order(id: &str) -> (Vec<u32>, Vec<bool>) {
    const BEFORE_LETTERS: &str = "_-,;:!?.'\"()[]{}@*/\\&#%`^+<=>|~$0123456789";
    let places = id.chars().map(|letter| {
        let small = u32::from(letter.to_ascii_lowercase());
        BEFORE_LETTERS
            .find(letter)
            .map_or(small + 100, |place| place as u32)
    });
    (
        places.collect(),
        id.chars()
            .map(|letter| letter.is_ascii_uppercase())
            .collect(),
    )
}

#[cfg(test)]
#[path = "marked_message_tests.rs"]
mod tests;
