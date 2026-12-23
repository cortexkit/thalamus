//! Full compaction reads of original logical transcript rows.

use std::collections::HashMap;

use cortexkit_role_compaction::part::{FileMedia, Part, PartBody, Seal, ToolPart, ToolStatus};
use cortexkit_role_compaction::read::{Entry, HostPart, Role};
use serde_json::{Map, Value};

type Fields = Map<String, Value>;
type Read<T> = Result<T, &'static str>;

/// Project a verified shared record without replaying it or applying a view.
/// The caller checks positions, result slots, and media across the original stream.
/// Those fields refer to storage, not to the Full read shape.
pub fn entry(record: &Value) -> Result<Entry, &'static str> {
    let record = object(record, "shared record is not an object")?;
    only(record, &["position", "entry", "tags", "display"], &[])?;
    number(record, "position")?;
    if record.get("display").is_some_and(|value| !value.is_null()) {
        return Err("shared record display metadata is not supported");
    }
    let row = record
        .get("entry")
        .and_then(Value::as_object)
        .ok_or("shared entry is not an object")?;
    only(
        row,
        &["source_entry", "source_mid", "at_ms", "role", "parts"],
        &[],
    )?;
    let ordinal = number(row, "source_entry")?;
    let mid = string(row, "source_mid")?;
    let written_at = row
        .get("at_ms")
        .and_then(Value::as_u64)
        .ok_or("shared entry timestamp is missing or not representable")?;
    let role = match string(row, "role")? {
        "user" => Role::User,
        "assistant" => Role::Assistant,
        "tool" => Role::Unknown("tool".into()),
        "system" => Role::System,
        _ => return Err("unsupported shared entry role"),
    };

    let mut tags = HashMap::new();
    for tag in array(record, "tags")? {
        let tag = object(tag, "shared tag is not an object")?;
        only(tag, &["part_id", "number"], &[])?;
        if tags
            .insert(string(tag, "part_id")?, number(tag, "number")?)
            .is_some()
        {
            return Err("shared part has more than one tag");
        }
    }
    let mut parts = Vec::new();
    let mut host_parts = Vec::new();
    for value in array(row, "parts")? {
        let fields = object(value, "shared part is not an object")?;
        let mut part = part(fields)?;
        part.tag = tags.remove(part.id.as_str());
        if flag(fields, "host_written")? {
            host_parts.push(HostPart::new(part.id.clone()));
        }
        parts.push(part);
    }
    if !tags.is_empty() {
        return Err("shared tag has no corresponding part");
    }
    // Construct the entry after attaching the stored tags: its digest covers them.
    let mut entry = Entry::new(ordinal, mid, role, written_at, parts);
    entry.host_parts = host_parts;
    Ok(entry)
}

fn part(fields: &Fields) -> Read<Part> {
    const COMMON: &[&str] = &["kind", "id", "seal", "omitted", "signature"];
    let body = match string(fields, "kind")? {
        "text" => {
            only(fields, COMMON, &["text", "host_written"])?;
            PartBody::Text {
                text: string(fields, "text")?.into(),
            }
        }
        "reasoning" => {
            only(fields, COMMON, &["text", "text_bytes"])?;
            PartBody::Reasoning {
                text: optional(fields, "text", Value::as_str)?.map(Into::into),
                text_bytes: optional(fields, "text_bytes", Value::as_u64)?,
            }
        }
        "file" => {
            only(
                fields,
                COMMON,
                &[
                    "media_ref",
                    "mime",
                    "bytes",
                    "sha256",
                    "name",
                    "width",
                    "height",
                ],
            )?;
            PartBody::File(file(fields)?)
        }
        "tool" => {
            only(
                fields,
                COMMON,
                &[
                    "call_id",
                    "name",
                    "input",
                    "status",
                    "provider_executed",
                    "output_format",
                    "output",
                    "output_bytes",
                    "cut",
                    "result_entry",
                    "result_index",
                ],
            )?;
            PartBody::Tool(tool(fields)?)
        }
        _ => return Err("unsupported shared part kind"),
    };
    let seal = match optional(fields, "seal", Value::as_str)? {
        None | Some("none") => Seal::None,
        Some("signed") => Seal::Signed,
        Some("encrypted") => Seal::Encrypted,
        _ => return Err("unsupported shared part seal"),
    };
    // The seal describes the part to the reader; the provider's signature data stays in storage.
    let mut part = Part::new(string(fields, "id")?, body).with_seal(seal);
    part.omitted = flag(fields, "omitted")?;
    Ok(part)
}

fn file(fields: &Fields) -> Read<FileMedia> {
    // This is a descriptor of stored bytes, not a path or a reference to fetch.
    let mut media = FileMedia::inline(string(fields, "mime")?, Some(number(fields, "bytes")?));
    media.name = optional(fields, "name", Value::as_str)?.map(str::to_owned);
    media.width = optional(fields, "width", Value::as_u64)?;
    media.height = optional(fields, "height", Value::as_u64)?;
    Ok(media)
}

fn tool(fields: &Fields) -> Read<ToolPart> {
    let status = match string(fields, "status")? {
        "running" => ToolStatus::Running,
        "completed" => ToolStatus::Completed,
        "error" => ToolStatus::Error,
        "denied" => ToolStatus::Denied,
        _ => return Err("unsupported shared tool status"),
    };
    let mut tool = ToolPart::new(
        string(fields, "call_id")?,
        string(fields, "name")?,
        fields
            .get("input")
            .ok_or("shared tool has no input")?
            .clone(),
        status,
    )
    .with_provider_executed(flag(fields, "provider_executed")?);
    if !matches!(
        optional(fields, "output_format", Value::as_str)?,
        None | Some("text")
    ) {
        return Err("unsupported shared tool output format");
    }
    let output = optional(fields, "output", Value::as_str)?;
    let output_bytes = optional(fields, "output_bytes", Value::as_u64)?;
    // The stored output already includes the original cut note, if any. Don't render it again.
    if let Some(output) = output {
        tool = tool.with_output(output);
    }
    if let Some(bytes) = output_bytes.or_else(|| output.map(|text| text.len() as u64)) {
        tool = tool.with_output_bytes(bytes);
    }
    Ok(tool)
}

fn object<'a>(value: &'a Value, error: &'static str) -> Read<&'a Fields> {
    value.as_object().ok_or(error)
}

fn only(fields: &Fields, common: &[&str], specific: &[&str]) -> Read<()> {
    if fields
        .keys()
        .all(|key| common.contains(&key.as_str()) || specific.contains(&key.as_str()))
    {
        Ok(())
    } else {
        Err("unsupported field in shared history")
    }
}

fn optional<'a, T>(
    fields: &'a Fields,
    key: &str,
    read: impl FnOnce(&'a Value) -> Option<T>,
) -> Read<Option<T>> {
    fields
        .get(key)
        .map(|value| read(value).ok_or("malformed field in shared history"))
        .transpose()
}

fn string<'a>(fields: &'a Fields, key: &str) -> Read<&'a str> {
    optional(fields, key, Value::as_str)?.ok_or("missing string in shared history")
}

fn number(fields: &Fields, key: &str) -> Read<u64> {
    optional(fields, key, Value::as_u64)?.ok_or("missing number in shared history")
}

fn flag(fields: &Fields, key: &str) -> Read<bool> {
    Ok(optional(fields, key, Value::as_bool)?.unwrap_or(false))
}

fn array<'a>(fields: &'a Fields, key: &str) -> Read<&'a [Value]> {
    fields
        .get(key)
        .and_then(Value::as_array)
        .map(Vec::as_slice)
        .ok_or("missing or malformed array in shared history")
}

#[cfg(test)]
mod tests;
