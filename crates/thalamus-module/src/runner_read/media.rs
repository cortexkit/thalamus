//! Where an anthropic-messages message keeps its payloads, and each admitted message's
//! descriptor record, for `media: "descriptors"` reads.
//!
//! The record is computed from the message exactly as an inline read serves it (the
//! first-admitted native bytes with only the profile's cache markers stripped) when the
//! gateway admits the message, in the admission's own transaction. A descriptors read
//! loads the record, never the message's provenance, except once for a message that has
//! none (an import, a pre-upgrade admission, or one whose record could not be computed),
//! when it computes the record from the provenance and stores it.
//!
//! Top-level parts are the `content` blocks keyed by position (`"0"`, `"1"`, …), as the
//! read's tags name them; string `content` is the one part `"0"`. Payloads, in order:
//!
//! - a `text` block is text: the whole block becomes a `text_ref` with its part key. A
//!   string `content` likewise.
//! - an `image`, `document`, `file` or `audio` block with a base64 source is byte-backed
//!   media: the whole block becomes a `media_ref`. A text source's `data` is text; a URL
//!   source stays inline.
//! - a `tool_use` block's `input` is the call's arguments (`args_ref`, with its `name`).
//! - a `tool_result` block's string `content` is text; in a block list, each block is
//!   described as above but nested (no part key). `tool_use_id` and `is_error` stay.
//! - `thinking` text and `redacted_thinking` data are reasoning; signatures stay.
//! - any other string is text, except members that identify or pair a value.
use super::*;
use rusqlite::{params, Connection, OptionalExtension};
use thalamus_runner_core::media::{self, Described, Payload};

pub(crate) const NAMESPACE: &str = "cc_runner_media";
/// A namespace of its own, so a rollback build that predates descriptor reads never
/// sees a chain version it cannot open.
pub(crate) const MIGRATIONS: &[cortexkit_store::Migration] = &[cortexkit_store::Migration {
    version: 1,
    statements: "CREATE TABLE cc_runner_media (
        lineage_id TEXT NOT NULL, ordinal INTEGER NOT NULL CHECK (ordinal >= 0),
        digest TEXT NOT NULL, parts TEXT NOT NULL, optional TEXT NOT NULL,
        base_bytes INTEGER NOT NULL CHECK (base_bytes > 0),
        base TEXT NOT NULL CHECK (length(CAST(base AS BLOB)) = base_bytes),
        PRIMARY KEY (lineage_id, ordinal)
    ) WITHOUT ROWID;",
}];

/// Install the descriptor table on `store`, refusing a store from a newer build.
pub(crate) fn enable(store: &cortexkit_store::SqliteStore) -> Result<(), String> {
    if store
        .migrate(NAMESPACE, MIGRATIONS)
        .map_err(|e| e.to_string())?
        .store_ahead()
    {
        return Err(format!("{NAMESPACE} schema is ahead of this binary"));
    }
    Ok(())
}

/// Every payload location of `message`, in message order.
pub(crate) fn payloads(message: &Value) -> Vec<Payload> {
    let mut out = Vec::new();
    if let Some(object) = message.as_object() {
        for (key, value) in object {
            if key != "content" {
                media::strings(value, &media::pointer("", key), &|_| false, &mut out);
            }
        }
    }
    match &message["content"] {
        Value::String(text) => out.push(media::text("/content".into(), Some("0".into()), text)),
        Value::Array(blocks) => {
            for (index, item) in blocks.iter().enumerate() {
                block(
                    item,
                    &format!("/content/{index}"),
                    Some(index.to_string()),
                    &mut out,
                );
            }
        }
        _ => {}
    }
    out
}

fn block(value: &Value, at: &str, part: Option<String>, out: &mut Vec<Payload>) {
    let none = |_: &str| false;
    match value["type"].as_str() {
        Some("text") if value["text"].is_string() => out.push(media::text(
            at.into(),
            part,
            value["text"].as_str().unwrap_or_default(),
        )),
        Some("image" | "document" | "file" | "audio") => source(value, at, part, out),
        Some("tool_use" | "server_tool_use") => {
            media::strings(value, at, &|key| key == "input", out);
            if let Some(input) = value.get("input") {
                out.push(media::arguments(
                    format!("{at}/input"),
                    value["name"].as_str().unwrap_or_default(),
                    input,
                ));
            }
        }
        Some("tool_result") => {
            media::strings(value, at, &|key| key == "content", out);
            match &value["content"] {
                Value::String(text) => out.push(media::text(format!("{at}/content"), None, text)),
                Value::Array(blocks) => {
                    for (index, item) in blocks.iter().enumerate() {
                        block(item, &format!("{at}/content/{index}"), None, out);
                    }
                }
                _ => {}
            }
        }
        Some("thinking") if value["thinking"].is_string() => out.push(media::reasoning(
            format!("{at}/thinking"),
            value["thinking"].as_str().unwrap_or_default(),
        )),
        Some("redacted_thinking") if value["data"].is_string() => out.push(media::reasoning(
            format!("{at}/data"),
            value["data"].as_str().unwrap_or_default(),
        )),
        _ => media::strings(value, at, &none, out),
    }
}

fn source(value: &Value, at: &str, part: Option<String>, out: &mut Vec<Payload>) {
    let source = &value["source"];
    match source["type"].as_str() {
        Some("base64") => {
            let decoded = source["data"].as_str().and_then(media::base64_bytes);
            match (source["media_type"].as_str(), decoded) {
                (Some(mime), Some(bytes)) => out.push(media::media(at.into(), part, mime, &bytes)),
                _ => media::strings(value, at, &|_| false, out),
            }
        }
        Some("text") => {
            media::strings(value, at, &|key| key == "source", out);
            if let Some(text) = source["data"].as_str() {
                out.push(media::text(format!("{at}/source/data"), None, text));
            }
        }
        Some("content") => {
            media::strings(value, at, &|key| key == "source", out);
            for (index, item) in source["content"]
                .as_array()
                .into_iter()
                .flatten()
                .enumerate()
            {
                block(item, &format!("{at}/source/content/{index}"), None, out);
            }
        }
        _ => media::strings(value, at, &|_| false, out),
    }
}

/// The top-level parts of `message`, keyed as the read's tags key them.
pub(crate) fn parts(message: &Value) -> Vec<(String, &Value)> {
    match &message["content"] {
        Value::Array(blocks) => blocks
            .iter()
            .enumerate()
            .map(|(index, block)| (index.to_string(), block))
            .collect(),
        content => vec![("0".into(), content)],
    }
}

/// The JSON pointer of top-level part `part` in a message's `content`.
pub(crate) fn part_pointer(message: &Value, part: u32) -> String {
    if message["content"].is_array() {
        format!("/content/{part}")
    } else {
        "/content".into()
    }
}

/// The descriptor record of `message`, as an inline read serves it: the model's text
/// cleaned of the tag notation it wrote. Every message a read serves was admitted under
/// the gateway's tag-rendering rules ([`crate::async_compaction::admission::RULES`]), so
/// its text is cleaned for a tag-rendering run. A read refuses a message with content
/// but no admission record under those rules before serving its descriptors.
pub(crate) fn describe(message: &Value) -> Result<Described, String> {
    let cleaned = codec::exposed_value(
        message,
        cortexkit_role_llm_runner::tags::TextWriter::TagRenderingRun,
    )
    .map_err(|error| format!("{error:?}"))?;
    let message = cleaned.as_ref().unwrap_or(message);
    Described::intake(message, &parts(message), payloads(message))
}

fn json<T: Serialize>(value: &T) -> rusqlite::Result<String> {
    serde_json::to_string(value).map_err(|e| rusqlite::Error::ToSqlConversionFailure(Box::new(e)))
}

/// Store `ordinal`'s record in `conn`'s transaction. A record already there is kept:
/// an admitted message is immutable, so it was computed from the same bytes.
pub(crate) fn put(
    conn: &Connection,
    lineage: &str,
    ordinal: u64,
    described: &Described,
) -> rusqlite::Result<()> {
    let base = json(&described.base)?;
    conn.execute(
        "INSERT OR IGNORE INTO cc_runner_media (lineage_id, ordinal, digest, parts, optional, base_bytes, base)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
        params![
            lineage,
            ordinal as i64,
            described.digest,
            json(&described.part_digests)?,
            json(&described.optional)?,
            base.len(),
            base
        ],
    )?;
    Ok(())
}

/// Compute and store the record of an admitted source, from its first-admitted bytes.
/// A record that cannot be computed is logged and left out: admission never fails for
/// it, and a descriptors read computes a missing record once from the same bytes.
pub(crate) fn admit(conn: &Connection, lineage: &str, ordinal: u64, provenance: &[u8]) {
    let outcome = codec::inline_value(provenance)
        .map_err(|e| format!("{e:?}"))
        .and_then(|message| describe(&message))
        .and_then(|described| put(conn, lineage, ordinal, &described).map_err(|e| e.to_string()));
    if let Err(error) = outcome {
        tracing::warn!(reason = "message_descriptors_unrecorded", ordinal, %error, "descriptor record not stored with the admission");
    }
}

/// `ordinal`'s stored record, or `None` when it has none.
pub(crate) fn load(
    conn: &Connection,
    lineage: &str,
    ordinal: u64,
) -> rusqlite::Result<Option<Described>> {
    let corrupt = |column, error: serde_json::Error| {
        rusqlite::Error::FromSqlConversionFailure(
            column,
            rusqlite::types::Type::Text,
            Box::new(error),
        )
    };
    conn.query_row(
        "SELECT digest, parts, optional, base FROM cc_runner_media WHERE lineage_id = ?1 AND ordinal = ?2",
        params![lineage, ordinal as i64],
        |row| {
            let parts: String = row.get(1)?;
            let optional: String = row.get(2)?;
            let base: String = row.get(3)?;
            #[cfg(test)]
            LOADED_BYTES.with(|n| n.set(n.get() + parts.len() + optional.len() + base.len()));
            Ok(Described {
                digest: row.get(0)?,
                part_digests: serde_json::from_str(&parts).map_err(|e| corrupt(1, e))?,
                optional: serde_json::from_str(&optional).map_err(|e| corrupt(2, e))?,
                base: serde_json::from_str(&base).map_err(|e| corrupt(3, e))?,
                forced: Vec::new(),
            })
        },
    )
    .optional()
}

#[cfg(test)]
thread_local! {
    /// Stored descriptor bytes loaded, for the cost tests.
    pub(crate) static LOADED_BYTES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

impl RunnerRead {
    /// `ordinal`'s record, computing and storing it from the message's provenance the one
    /// time a message admitted without a record is read in descriptors mode.
    pub(super) fn described(&self, lineage: &str, ordinal: u64) -> Result<Described, Refusal> {
        if let Some(found) = self
            .store
            .with_read(|conn| load(conn, lineage, ordinal))
            .map_err(Refusal::unavailable)?
        {
            return Ok(found);
        }
        #[cfg(test)]
        self.backfills
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let provenance = self.provenance(lineage, ordinal)?;
        tracing::info!(
            reason = "message_descriptors_backfilled",
            ordinal,
            "descriptor record computed for an earlier admission"
        );
        let message = codec::inline_value(&provenance)?;
        let described = describe(&message).map_err(Refusal::unavailable)?;
        self.store
            .with_conn_fenced(|tx| put(tx, lineage, ordinal, &described))
            .map_err(Refusal::unavailable)?;
        Ok(described)
    }
}

#[cfg(test)]
mod tests;
