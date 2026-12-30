use super::{
    host_unavailable, internal, not_found, older_opencode2, source_changed, unreadable,
    unsupported, CapturedRows, ListPart, MoveHosts, PartList, Refusal, Snapshot,
};
use crate::{
    agent_streams::records::record,
    neutral::opencode2::omitted,
    runner::import::{
        list::opencode2::{self, Family},
        marked_message::{self, Lost},
    },
};
use cortexkit_role_compaction::{part::Seal, read::Entry};
use rusqlite::{params, Connection, OptionalExtension, Row};
use serde::{de, Deserialize, Serialize};
use serde_json::{json, value::RawValue, Value};
use sha2::{Digest, Sha256};
use std::{
    borrow::Cow,
    collections::{HashMap, HashSet},
    fmt,
    fs::File,
    io::{BufWriter, ErrorKind, Write},
    num::NonZeroUsize,
    ops::Range,
    path::{Path, PathBuf},
};
use uuid::{Uuid, Variant, Version};

const IMPORT_MARKER_KEY: &str = "io.cortexkit.thalamus.import_id";
const SYNTHETIC_COMPLETION_KEY: &str = "io.cortexkit.thalamus.import.synthetic_completion";
const UNFINISHED_ERROR: &str =
    r#"{"type":"aborted","message":"This reply was unfinished when imported."}"#;

#[derive(Serialize, Deserialize)]
pub(super) struct ImportMarker {
    key: String,
    value: Uuid,
}

impl ImportMarker {
    fn add_to(info: &mut Value) -> Result<Self, Refusal> {
        if info["metadata"].is_null() {
            info["metadata"] = json!({});
        }
        let metadata = info["metadata"]
            .as_object_mut()
            .ok_or_else(|| unreadable(None))?;
        let mut key = IMPORT_MARKER_KEY.to_owned();
        for suffix in 1.. {
            if !metadata.contains_key(&key) {
                break;
            }
            key = format!("{IMPORT_MARKER_KEY}.{suffix}");
        }
        let value = Uuid::new_v4();
        metadata.insert(key.clone(), Value::String(value.to_string()));
        Ok(Self { key, value })
    }

    pub(super) fn valid(&self) -> bool {
        self.value.get_version() == Some(Version::Random)
            && self.value.get_variant() == Variant::RFC4122
            && (self.key == IMPORT_MARKER_KEY
                || self
                    .key
                    .strip_prefix(IMPORT_MARKER_KEY)
                    .and_then(|suffix| suffix.strip_prefix('.'))
                    .and_then(|suffix| suffix.parse::<NonZeroUsize>().ok())
                    .is_some())
    }

    pub(super) fn matches(&self, info: &Value) -> bool {
        info["metadata"][&self.key].as_str() == Some(self.value.to_string().as_str())
    }
}

pub(super) fn resolve(location: &Path, root: &Path) -> Result<PathBuf, Refusal> {
    let path = location
        .canonicalize()
        .map_err(|error| match error.kind() {
            ErrorKind::NotFound => not_found(),
            _ => host_unavailable(error),
        })?;
    if opencode2::is_own_database(&path, root) {
        return Err(not_found());
    }
    Ok(path)
}

#[derive(PartialEq, Serialize)]
struct Fingerprint {
    version: Option<String>,
    updated: i64,
    messages: i64,
    seq: Option<i64>,
    last_message_update: Option<i64>,
    parts: i64,
    last_part_update: Option<i64>,
    /// What the messages that the Magic Context plugin had marked are made from again: how
    /// many parts, and when a message and a part of them last changed.
    #[serde(skip_serializing_if = "Option::is_none")]
    marked: Option<(i64, i64, Option<i64>)>,
    /// The digest of the marked messages that OpenCode 2 has no row of.
    #[serde(skip_serializing_if = "Option::is_none")]
    lost: Option<String>,
}

fn header(conn: &Connection, native: &str) -> rusqlite::Result<Option<(Option<String>, i64)>> {
    conn.query_row(
        "SELECT version, time_updated FROM session_v2 WHERE id=?1 AND parent_id IS NULL",
        [native],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )
    .optional()
}

fn fingerprint(
    conn: &Connection,
    native: &str,
    (version, updated): (Option<String>, i64),
    has_old_tables: bool,
    lost: &[Lost],
) -> rusqlite::Result<Fingerprint> {
    let (messages, seq, last_message_update) = conn.query_row(
        "SELECT COUNT(*), MAX(seq), MAX(time_updated) FROM session_message WHERE session_id=?1",
        [native],
        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
    )?;
    let (parts, last_part_update) = conn.query_row(
        "SELECT COUNT(*), MAX(time_updated) FROM session_part WHERE session_id=?1",
        [native],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )?;
    let marked = if has_old_tables {
        conn.query_row(
            "SELECT COUNT(part.id), MAX(message.time_updated), MAX(part.time_updated)
             FROM session_message AS row
             CROSS JOIN message ON message.id=row.id AND message.session_id=row.session_id
             LEFT JOIN part ON part.message_id=message.id
             WHERE row.session_id=?1 AND row.type='compaction' AND json_valid(row.data)
                AND instr(json_extract(row.data, '$.summary'), ?2)=1",
            [native, marked_message::SUMMARY],
            |row| {
                let changed: Option<i64> = row.get(1)?;
                changed
                    .map(|changed| Ok((row.get(0)?, changed, row.get(2)?)))
                    .transpose()
            },
        )?
    } else {
        None
    };
    Ok(Fingerprint {
        version,
        updated,
        messages,
        seq,
        last_message_update,
        parts,
        last_part_update,
        marked,
        lost: (!lost.is_empty()).then(|| {
            let mut digest = Sha256::new();
            for message in lost {
                digest.update(format!("{}\n{}\n", message.id, message.data));
            }
            format!("{:x}", digest.finalize())
        }),
    })
}

pub(super) fn snapshot(
    hosts: &dyn MoveHosts,
    location: &Path,
    root: &Path,
    native: &str,
    destination: &str,
    image: &Path,
) -> Result<Snapshot, Refusal> {
    let path = resolve(location, root)?;
    let (folder, rows, expected, marker) = opencode2::open_store(&path)
        .map_err(read_error)?
        .read(|conn| Ok(capture(conn, hosts, native, destination, image)))
        .map_err(read_error)??;
    let (location, root, native) = (location.to_owned(), root.to_owned(), native.to_owned());
    let check = move || {
        if resolve(&location, &root).map_err(|_| source_changed())? != path {
            return Err(source_changed());
        }
        let current = opencode2::open_store(&path)
            .map_err(read_error)?
            .read(|conn| {
                let tx = conn.unchecked_transaction()?;
                let (has_old_tables, lost) = old_messages(&tx, &native)?;
                Ok(header(&tx, &native)?
                    .map(|row| fingerprint(&tx, &native, row, has_old_tables, &lost))
                    .transpose()?)
            })
            .map_err(read_error)?;
        if current.as_ref() != Some(&expected) {
            return Err(source_changed());
        }
        serde_json::to_value(expected).map_err(internal)
    };
    Ok(Snapshot {
        folder,
        rows,
        check: Box::new(check),
        opencode_marker: Some(marker),
    })
}

pub(super) fn read_error(error: crate::Error) -> Refusal {
    if error.to_string() == "database_read_busy" {
        source_changed()
    } else {
        host_unavailable(error)
    }
}

fn capture(
    conn: &Connection,
    hosts: &dyn MoveHosts,
    native: &str,
    destination: &str,
    image: &Path,
) -> Result<(String, CapturedRows, Fingerprint, ImportMarker), Refusal> {
    let tx = conn.unchecked_transaction().map_err(host_unavailable)?;
    let row = header(&tx, native)
        .map_err(host_unavailable)?
        .ok_or_else(not_found)?;
    let family = opencode2::candidate_family(row.0.as_deref())
        .ok_or_else(|| unsupported(opencode2::unproven_version()))?;
    let (has_old_tables, lost) = old_messages(&tx, native).map_err(host_unavailable)?;
    let stamp = fingerprint(&tx, native, row, has_old_tables, &lost).map_err(host_unavailable)?;
    let (folder, mut info) = tx
        .query_row("SELECT * FROM session_v2 WHERE id=?1", [native], info)
        .map_err(host_unavailable)?;
    if destination != native {
        // The import API takes session info and messages with embedded parts; it assigns
        // both sets of child rows to info.id. The children keep their own IDs and data.
        info["id"] = json!(destination);
    }
    let marker = ImportMarker::add_to(&mut info)?;
    let mut out = BufWriter::new(File::create_new(image).map_err(internal)?);
    out.write_all(b"{\"info\":").map_err(internal)?;
    serde_json::to_writer(&mut out, &info).map_err(internal)?;
    out.write_all(b",\"messages\":[").map_err(internal)?;
    let mut source = Source {
        split_ordinals: HashMap::new(),
        model: info["model"].clone(),
        modern_attachments: match family {
            // The converter stores data-URL images as inline files, without an
            // @file label that could take a separate position in the draft.
            Family::Converted => true,
            Family::Native => modern_attachments(stamp.version.as_deref()),
        },
    };
    let ordinals = &mut source.split_ordinals;
    let mut rows = Rows {
        hosts,
        out: &mut out,
        values: Vec::new(),
    };
    messages(&tx, native, has_old_tables, lost, &mut rows, ordinals)?;
    let values = rows.values;
    out.write_all(b"],\"location\":").map_err(internal)?;
    serde_json::to_writer(&mut out, &json!({"directory": folder})).map_err(internal)?;
    out.write_all(b"}").map_err(internal)?;
    out.flush().map_err(internal)?;
    out.get_ref().sync_all().map_err(internal)?;
    Ok((
        folder,
        CapturedRows {
            values,
            opencode: Some(source),
        },
        stamp,
        marker,
    ))
}

/// Whether the store has OpenCode 1's tables, and the marked messages of the person's that
/// are only there.
fn old_messages(conn: &Connection, native: &str) -> rusqlite::Result<(bool, Vec<Lost>)> {
    let has_old_tables = marked_message::has_old_tables(conn)?;
    let lost = if has_old_tables {
        marked_message::lost(conn, native)?
    } else {
        Vec::new()
    };
    Ok((has_old_tables, lost))
}

/// The messages of a chat on their way into the file that the import installs it from.
struct Rows<'a, W> {
    hosts: &'a dyn MoveHosts,
    out: &'a mut W,
    values: Vec<Value>,
}

impl<W: Write> Rows<'_, W> {
    /// Write the message `id`. `last_part` is the time of a reply's last part.
    fn push(
        &mut self,
        id: String,
        kind: &str,
        data: &str,
        parts: &[String],
        last_part: Option<u64>,
    ) -> Result<(), Refusal> {
        // Splice the stored `data` into OpenCode's public message shape. Re-encoding
        // the row would change number formatting or key order in content.
        let message = String::from_utf8(record(&id, kind, data)).map_err(internal)?;
        let hydrated = self
            .hosts
            .hydrate_opencode(&message, parts)
            .map_err(|_| unreadable(Some(id.clone())))?;
        let hydrated = crate::agent_streams::records::portable_row(&hydrated)
            .map_err(|_| unreadable(Some(id.clone())))?;
        let hydrated =
            older_opencode2::todays_form(&hydrated).ok_or_else(|| unreadable(Some(id.clone())))?;
        // Report an unsupported attachment even when the reply is also unfinished.
        let parse = |raw: &str| {
            serde_json::from_str::<Value>(raw).map_err(|_| unreadable(Some(id.clone())))
        };
        let mut value = parse(&hydrated)?;
        if opencode2::references_blob(&value) {
            return Err(unsupported(opencode2::blob_refusal(id)));
        }
        let hydrated = if kind == "assistant" {
            let finished = finish_interrupted(&hydrated, last_part)
                .ok_or_else(|| unreadable(Some(id.clone())))?;
            if let Cow::Owned(updated) = &finished {
                value = parse(updated)?;
            }
            finished
        } else {
            Cow::Borrowed(hydrated.as_ref())
        };
        if !self.values.is_empty() {
            self.out.write_all(b",").map_err(internal)?;
        }
        self.out.write_all(hydrated.as_bytes()).map_err(internal)?;
        self.values.push(value);
        Ok(())
    }
}

/// Write the chat's messages in their order, each of the `lost` ones where it stood.
fn messages(
    conn: &Connection,
    native: &str,
    has_old_tables: bool,
    lost: Vec<Lost>,
    out: &mut Rows<'_, impl Write>,
    split_ordinals: &mut HashMap<String, Vec<u64>>,
) -> Result<(), Refusal> {
    let mut page = conn
        .prepare(
            "SELECT id, type, seq, data FROM session_message
         WHERE session_id=?1 AND seq>?2 ORDER BY seq LIMIT 128",
        )
        .map_err(host_unavailable)?;
    let mut parts = conn
        .prepare(
            "SELECT * FROM session_part WHERE session_id=?1 AND message_id=?2 ORDER BY ordinal",
        )
        .map_err(host_unavailable)?;
    let ordinal_column = parts.column_index("ordinal").map_err(host_unavailable)?;
    let time_columns =
        ["time_created", "time_updated"].map(|column| parts.column_index(column).ok());
    let mut lost = lost.into_iter().peekable();
    let mut after = i64::MIN;
    loop {
        let mut batch = page
            .query(params![native, after])
            .map_err(host_unavailable)?;
        let mut seen = 0;
        while let Some(row) = batch.next().map_err(host_unavailable)? {
            let id: String = row.get(0).map_err(host_unavailable)?;
            let mut kind: String = row.get(1).map_err(host_unavailable)?;
            after = row.get(2).map_err(host_unavailable)?;
            let earlier = |lost: &Lost| lost.before.is_some_and(|before| before <= after);
            while let Some(message) = lost.next_if(earlier) {
                out.push(message.id, "user", &message.data, &[], None)?;
            }
            let mut data: String = row.get(3).map_err(host_unavailable)?;
            if has_old_tables && kind == "compaction" {
                let original =
                    marked_message::original(conn, native, &id, &data).map_err(host_unavailable)?;
                if let Some(original) = original {
                    (kind, data) = ("user".into(), original);
                }
            }
            let mut cursor = parts.query(params![native, id]).map_err(host_unavailable)?;
            let mut last_part = Some(0);
            let mut ordinals = Vec::new();
            let mut parts = Vec::new();
            while let Some(part) = cursor.next().map_err(host_unavailable)? {
                ordinals.push(
                    crate::sqlite_integer::read_u64(part, ordinal_column)
                        .map_err(host_unavailable)?,
                );
                parts.push(part.get("data").map_err(host_unavailable)?);
                if kind == "assistant" {
                    last_part = last_part.and_then(|latest| {
                        time_columns
                            .iter()
                            .flatten()
                            .try_fold(latest, |latest, &column| {
                                let at = part.get::<_, Option<i64>>(column).ok()?.unwrap_or(0);
                                Some(latest.max(u64::try_from(at).ok()?))
                            })
                    });
                }
            }
            if !ordinals.is_empty() {
                split_ordinals.insert(id.clone(), ordinals);
            }
            out.push(id, &kind, &data, &parts, last_part)?;
            seen += 1;
        }
        if seen < 128 {
            for message in lost {
                out.push(message.id, "user", &message.data, &[], None)?;
            }
            return Ok(());
        }
    }
}

// Borrow values to locate their original bytes; duplicate keys would make an edit ambiguous.
struct Fields<'a>(HashMap<String, &'a RawValue>);

impl<'de> Deserialize<'de> for Fields<'de> {
    fn deserialize<D: de::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Object;
        impl<'de> de::Visitor<'de> for Object {
            type Value = Fields<'de>;

            fn expecting(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
                out.write_str("an object without duplicate keys")
            }

            fn visit_map<M: de::MapAccess<'de>>(self, mut map: M) -> Result<Self::Value, M::Error> {
                let mut fields = HashMap::new();
                while let Some((key, raw)) = map.next_entry()? {
                    if fields.insert(key, raw).is_some() {
                        return Err(de::Error::custom("duplicate object key"));
                    }
                }
                Ok(Fields(fields))
            }
        }
        deserializer.deserialize_map(Object)
    }
}

fn finish_interrupted(raw: &str, last_part: Option<u64>) -> Option<Cow<'_, str>> {
    let Fields(message) = serde_json::from_str(raw).ok()?;
    let time = message.get("time")?.get();
    let Fields(times) = serde_json::from_str(time).ok()?;
    let completed = times.get("completed").map(|v| v.get());
    if let Some(recorded) = completed.filter(|&value| value != "null") {
        serde_json::from_str::<serde_json::Number>(recorded).ok()?;
        return Some(Cow::Borrowed(raw));
    }

    // The import route drops assistants without a completion time. Use only times
    // already recorded in the reply, and mark the completion as synthetic.
    let created: u64 = serde_json::from_str(times.get("created")?.get()).ok()?;
    let mut latest = created.max(last_part?);
    for field in ["firstToken", "streamed"] {
        if let Some(at) = times
            .get(field)
            .and_then(|v| serde_json::from_str::<u64>(v.get()).ok())
        {
            // Count absolute epoch milliseconds, not a duration, flag or a finer unit.
            if at == created || (at > created && at / 1000 < created) {
                latest = latest.max(at);
            }
        }
    }
    let items: Vec<&RawValue> = serde_json::from_str(message.get("content")?.get()).ok()?;
    for item in items {
        let Fields(item) = serde_json::from_str(item.get()).ok()?;
        let kind: String = serde_json::from_str(item.get("type")?.get()).ok()?;
        if kind.is_empty() {
            return None;
        }
        if let Some(time) = item.get("time").filter(|v| v.get() != "null") {
            let Fields(times) = serde_json::from_str(time.get()).ok()?;
            for value in times.values().filter(|v| v.get() != "null") {
                latest = latest.max(serde_json::from_str(value.get()).ok()?);
            }
        }
    }

    let mut edits = Vec::new();
    match completed {
        Some(null) => edits.push((span(raw, null), latest.to_string())),
        None => edits.push(member(raw, time, format!(r#", "completed":{latest}"#))),
    }
    let mut extra = String::new();
    match message.get("error").map(|v| v.get()) {
        Some("null") => edits.push((span(raw, message["error"].get()), UNFINISHED_ERROR.into())),
        Some(error) => {
            let Fields(error) = serde_json::from_str(error).ok()?;
            let _: String = serde_json::from_str(error.get("type")?.get()).ok()?;
        }
        None => extra.push_str(&format!(r#", "error":{UNFINISHED_ERROR}"#)),
    }
    if let Some(metadata) = message.get("metadata") {
        let metadata = metadata.get();
        let Fields(fields) = serde_json::from_str(metadata).ok()?;
        let mut key = SYNTHETIC_COMPLETION_KEY.to_owned();
        for suffix in 1.. {
            if !fields.contains_key(&key) {
                break;
            }
            key = format!("{SYNTHETIC_COMPLETION_KEY}.{suffix}");
        }
        let comma = if fields.is_empty() { "" } else { "," };
        edits.push(member(raw, metadata, format!(r#"{comma}"{key}":true"#)));
    } else {
        extra.push_str(&format!(
            r#", "metadata":{{"{SYNTHETIC_COMPLETION_KEY}":true}}"#
        ));
    }
    if !extra.is_empty() {
        edits.push(member(raw, raw.trim_end(), extra));
    }
    edits.sort_unstable_by_key(|(span, _)| span.start);
    let mut updated = String::with_capacity(raw.len());
    let mut cursor = 0;
    for (span, value) in edits {
        updated.push_str(&raw[cursor..span.start]);
        updated.push_str(&value);
        cursor = span.end;
    }
    updated.push_str(&raw[cursor..]);
    Some(Cow::Owned(updated))
}

fn span(raw: &str, value: &str) -> Range<usize> {
    let start = value.as_ptr() as usize - raw.as_ptr() as usize;
    start..start + value.len()
}

fn member(raw: &str, object: &str, field: String) -> (Range<usize>, String) {
    let close = span(raw, object).end - 1;
    (close..close, field)
}

pub(super) struct Source {
    // Hydration preserves order but not the SQLite ordinal itself.
    split_ordinals: HashMap<String, Vec<u64>>,
    model: Value,
    modern_attachments: bool,
}

fn modern_attachments(version: Option<&str>) -> bool {
    version
        .and_then(|version| version.strip_prefix("2.4."))
        .and_then(|patch| patch.parse::<u64>().ok())
        .is_some_and(|patch| patch >= 6)
}

pub(super) fn own_parts(
    row: &Value,
    entry: &Entry,
    model: &Value,
    version: Option<&str>,
    ordinals: Vec<u64>,
) -> Result<PartList, Refusal> {
    let split_ordinals = if ordinals.is_empty() {
        HashMap::new()
    } else {
        HashMap::from([(entry.mid.clone(), ordinals)])
    };
    Source {
        split_ordinals,
        model: Value::Null,
        modern_attachments: modern_attachments(version),
    }
    .parts(row, entry, model)
}

impl Source {
    pub(super) fn replay_models<'a>(&'a self, rows: &'a [Value]) -> Vec<&'a Value> {
        // The next stored assistant reply normally identifies the model that first
        // replayed a row. At the end of the chat only the selected model is known.
        let mut next_model = &self.model;
        let mut models: Vec<_> = rows
            .iter()
            .rev()
            .map(|row| {
                let model = next_model;
                if row["type"] == "assistant" && row["model"].is_object() {
                    next_model = &row["model"];
                }
                model
            })
            .collect();
        models.reverse();
        models
    }

    pub(super) fn parts(
        &self,
        row: &Value,
        entry: &Entry,
        model: &Value,
    ) -> Result<PartList, Refusal> {
        let bad_part = || unreadable(Some(entry.mid.clone()));
        let (host_count, draft_count, kept) = match row["type"].as_str() {
            Some("assistant") => {
                let items = array(&row["content"]);
                let (draft, count) = assistant_draft(row, items, model);
                let ordinals = self.split_ordinals.get(&entry.mid);
                let kept = entry
                    .parts
                    .iter()
                    .map(|part| {
                        let index = part.id.parse::<usize>().map_err(|_| bad_part())?;
                        let position = *draft.get(index).ok_or_else(bad_part)?;
                        let native = ordinals
                            .map_or(Some(index as u64), |ordinals| ordinals.get(index).copied())
                            .ok_or_else(bad_part)?;
                        let descriptor = ListPart::new(
                            &entry.mid,
                            native,
                            position,
                            part,
                            part.seal == Seal::Signed,
                            items[index]["type"].as_str().unwrap_or_default(),
                        );
                        Ok((position, descriptor))
                    })
                    .collect::<Result<_, Refusal>>()?;
                (items.len(), count, kept)
            }
            Some("user") => {
                let (draft, count) = user_draft(row, self.modern_attachments);
                let kept = entry
                    .parts
                    .iter()
                    .map(|part| {
                        let &(native, position) = draft.get(&part.id).ok_or_else(bad_part)?;
                        Ok((
                            position,
                            ListPart::new(&entry.mid, native, position, part, false, "text"),
                        ))
                    })
                    .collect::<Result<_, Refusal>>()?;
                (draft.len(), count, kept)
            }
            _ => {
                // Other mapped rows carry at most one text part. System messages
                // in the draft have no message id on which to hang an old tag.
                let draft_count = if row["type"] == "system" {
                    0
                } else {
                    entry.parts.len()
                };
                let host_count = entry.parts.len().max(usize::from(row["text"].is_string()));
                let kept = entry
                    .parts
                    .iter()
                    .enumerate()
                    .map(|(index, part)| {
                        let native = index as u64;
                        let position = (index < draft_count).then_some(native);
                        (
                            position,
                            ListPart::new(&entry.mid, native, position, part, false, "text"),
                        )
                    })
                    .collect();
                (host_count, draft_count, kept)
            }
        };
        Ok(PartList {
            host_count,
            draft_count,
            kept,
        })
    }
}

fn array(value: &Value) -> &[Value] {
    value.as_array().map_or(&[], Vec::as_slice)
}

fn assistant_draft(row: &Value, items: &[Value], model: &Value) -> (Vec<Option<u64>>, usize) {
    // The host reads message.error and message.finish for cut replies. Older
    // releases also considered a timed reasoning item with no completion interrupted.
    // A row carries no version for the request that first replayed it.
    if omitted::cut(row)
        || items.iter().any(|item| {
            item["type"] == "reasoning"
                && item["time"].is_object()
                && item["time"]["completed"].is_null()
        })
    {
        return (vec![None; items.len()], 0);
    }
    let same_model = model.is_object()
        && row["model"]["providerID"] == model["providerID"]
        && row["model"]["id"] == model["id"];
    let mut count = 0;
    let positions = items
        .iter()
        .map(|item| {
            let text = item["text"].as_str().unwrap_or_default();
            let present = match item["type"].as_str() {
                Some("text") => !text.is_empty(),
                Some("reasoning") => !text.is_empty() || (same_model && item["native"].is_object()),
                // Tool results are folded into their calls when counting old tags.
                Some("tool") => true,
                _ => false,
            };
            present.then(|| {
                let position = count as u64;
                count += 1;
                position
            })
        })
        .collect();
    (positions, count)
}

type DraftSlots = HashMap<String, (u64, Option<u64>)>;

fn user_draft(row: &Value, modern_attachments: bool) -> (DraftSlots, usize) {
    let files = array(&row["files"]);
    // These parts can add draft positions in newer releases. The source session's
    // version cannot establish which draft first carried any part of the row.
    let unresolved = modern_attachments
        && files.iter().any(|file| {
            let mime = file["mime"].as_str().unwrap_or_default();
            audio_video(mime)
                || ((image(mime) || mime == "application/pdf")
                    && inline(file)
                    && file["mention"]["text"]
                        .as_str()
                        .is_some_and(|text| text.starts_with('@')))
        });
    let mut slots = HashMap::new();
    let mut count = 0;
    let mut slot = |key, width| {
        let native = slots.len() as u64;
        // For a labelled file the last slot is the media, after the draft-only label.
        count += width;
        let position = (!unresolved && width > 0).then(|| (count - 1) as u64);
        slots.insert(key, (native, position));
    };
    for (index, skill) in array(&row["skills"]).iter().enumerate() {
        slot(
            format!("skill:{index}"),
            usize::from(skill["text"].is_string()),
        );
    }
    if let Some(text) = row["text"].as_str() {
        slot("text".into(), usize::from(!text.is_empty()));
    }

    let mut seen = HashSet::new();
    for (index, file) in files.iter().enumerate() {
        let mime = file["mime"].as_str().unwrap_or_default();
        let name = file["name"].as_str();
        let mention = file["mention"]["text"]
            .as_str()
            .filter(|text| !text.is_empty());
        let width = match mime {
            "text/plain" | "application/x-directory" => 1,
            _ if image(mime) || mime == "application/pdf" => {
                let dedup = if modern_attachments {
                    inline(file)
                } else {
                    inline(file) && image(mime)
                };
                if dedup
                    && mention.is_some()
                    && !seen.insert((
                        mime,
                        name,
                        file["description"].as_str(),
                        mention,
                        file["data"].as_str(),
                    ))
                {
                    0
                } else {
                    let label = file["source"]["type"] == "uri"
                        && file["source"]["uri"].as_str().is_some_and(|uri| {
                            uri.get(..5)
                                .is_some_and(|scheme| scheme.eq_ignore_ascii_case("file:"))
                        });
                    1 + usize::from(label)
                }
            }
            _ => 0,
        };
        slot(format!("file:{index}"), width);
    }
    (slots, count)
}

fn inline(file: &Value) -> bool {
    file["source"]["type"] == "inline"
}

fn image(mime: &str) -> bool {
    matches!(
        mime,
        "image/png" | "image/jpeg" | "image/gif" | "image/webp"
    )
}

fn audio_video(mime: &str) -> bool {
    matches!(
        mime,
        "audio/wav"
            | "audio/mpeg"
            | "audio/aiff"
            | "audio/aac"
            | "audio/ogg"
            | "audio/flac"
            | "audio/mp4"
            | "video/mp4"
            | "video/mpeg"
            | "video/quicktime"
            | "video/x-msvideo"
            | "video/x-flv"
            | "video/webm"
            | "video/x-ms-wmv"
            | "video/3gpp"
    )
}

// session_v2 stores typed columns, unlike the stored JSON of messages and parts.
// The source chat's session information, rendered from its `session_v2` columns in the
// public JSON shape OpenCode's session import route takes for the new chat.
/// A column that a store from before OpenCode 2's first release may not have yet.
fn optional<T: rusqlite::types::FromSql>(
    row: &Row<'_>,
    column: &str,
) -> rusqlite::Result<Option<T>> {
    match row.get(column) {
        Err(rusqlite::Error::InvalidColumnName(_)) => Ok(None),
        value => value,
    }
}

fn info(row: &Row<'_>) -> rusqlite::Result<(String, Value)> {
    let folder = row
        .get::<_, Option<String>>("directory")?
        .unwrap_or_default();
    let mut info = json!({
        "id": row.get::<_, String>("id")?,
        "projectID": row.get::<_, String>("project_id")?,
        "location": { "directory": folder },
        "time": { "created": row.get::<_, i64>("time_created")?, "updated": row.get::<_, i64>("time_updated")? },
        "cost": row.get::<_, f64>("cost")?,
        "tokens": {
            "input": row.get::<_, i64>("tokens_input")?,
            "output": row.get::<_, i64>("tokens_output")?,
            "reasoning": row.get::<_, i64>("tokens_reasoning")?,
            "cache": { "read": row.get::<_, i64>("tokens_cache_read")?, "write": row.get::<_, i64>("tokens_cache_write")? }
        }
    });
    for (field, column) in [
        ("title", "title"),
        ("agent", "agent"),
        ("outcome", "idle_outcome"),
    ] {
        if let Some(value) = optional::<String>(row, column)? {
            info[field] = json!(value);
        }
    }
    for (field, column) in [
        ("model", "model"),
        ("metadata", "metadata"),
        ("revert", "revert"),
        ("permission", "permission"),
    ] {
        if let Some(value) = optional::<String>(row, column)? {
            info[field] = serde_json::from_str(&value).map_err(super::sql_error)?;
        }
    }
    for (field, column) in [
        ("busy", "time_busy"),
        ("idle", "time_idle"),
        ("viewed", "time_viewed"),
        ("compacting", "time_compacting"),
        ("archived", "time_archived"),
        ("suspended", "time_suspended"),
    ] {
        if let Some(value) = optional::<i64>(row, column)? {
            info["time"][field] = json!(value);
        }
    }
    Ok((folder, info))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn import_install_opencode_splices_completion_without_reencoding_the_reply() {
        let content = r#"[{"type":"reasoning", "time":{"created":22}},
 {"type":"tool","id":"call","state":{"input":{"z":1.2300e+02,"a":-0.0}},"time":{"completed":21,"ran":25}}]"#;
        let raw = format!(
            "{{\"id\":\"m\", \"time\": {{\"completed\":null, \"created\":20}}, \"content\": {content}, \"finish\":\"tool-calls\", \"cost\":1.0e-8}}"
        );
        let expected = raw.replace("\"completed\":null", "\"completed\":25");
        assert_eq!(
            finish_interrupted(&raw, Some(0)).as_deref(),
            Some(format!(
                r#"{}, "error":{UNFINISHED_ERROR}, "metadata":{{"{SYNTHETIC_COMPLETION_KEY}":true}}}}"#,
                &expected[..expected.len() - 1]
            ).as_str())
        );
    }

    #[test]
    fn import_install_opencode_keeps_an_existing_error_and_metadata() {
        let raw = format!(
            r#"{{"time":{{"created":20}}, "content":[], "metadata":{{"{SYNTHETIC_COMPLETION_KEY}":false,"kept":3e1}}, "error":{{"type":"aborted","message":"kept"}}}}"#
        );
        let expected = raw
            .replace(r#""created":20"#, r#""created":20, "completed":20"#)
            .replace(
                "3e1}",
                &format!(r#"3e1,"{SYNTHETIC_COMPLETION_KEY}.1":true}}"#),
            );
        assert_eq!(
            finish_interrupted(&raw, Some(0)).as_deref(),
            Some(expected.as_str())
        );
        assert!(matches!(
            finish_interrupted(&expected, None),
            Some(Cow::Borrowed(_))
        ));
    }

    #[test]
    fn import_install_opencode_refuses_ambiguous_interrupted_shapes() {
        for raw in [
            r#"{"time":null,"content":[]}"#,
            r#"{"time":{"created":-1},"content":[]}"#,
            r#"{"time":{"created":1,"completed":"2"},"content":[]}"#,
            r#"{"time":{"created":1,"completed":null,"completed":2},"content":[]}"#,
            r#"{"time":{"created":1},"content":{}}"#,
            r#"{"time":{"created":1},"content":[{}]}"#,
            r#"{"time":{"created":1},"content":[{"type":"text","time":{"completed":"2"}}]}"#,
            r#"{"time":{"created":1},"content":[],"error":{}}"#,
            r#"{"time":{"created":1},"content":[],"metadata":[]}"#,
        ] {
            assert!(finish_interrupted(raw, Some(0)).is_none(), "{raw}");
        }
    }

    #[test]
    fn import_install_opencode_uses_recorded_part_and_stream_times() {
        for (stamps, part_time, expected) in [
            (r#""firstToken":10001,"streamed":10009"#, 10007, 10009),
            (r#""firstToken":23,"streamed":true"#, 10007, 10007),
            (r#""firstToken":10001000,"streamed":10"#, 0, 10000),
        ] {
            let raw = format!(r#"{{"time":{{"created":10000,{stamps}}}, "content":[]}}"#);
            let finished = finish_interrupted(&raw, Some(part_time)).unwrap();
            let row: Value = serde_json::from_str(&finished).unwrap();
            assert_eq!(row["time"]["completed"], expected, "{raw}");
        }
    }
}
