//! Small JSON splices keep every byte outside an explicitly selected field intact.

use super::CodecError;
use serde::de::{MapAccess, Visitor};
use serde::{Deserialize, Deserializer};
use serde_json::{value::RawValue, Value};
use std::ops::Range;

pub(super) struct Member<'a> {
    name: String,
    value: &'a RawValue,
    key_start: usize,
    value_range: Range<usize>,
}

struct Members<'a>(Vec<(String, &'a RawValue)>);

impl<'de> Deserialize<'de> for Members<'de> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct ObjectVisitor;
        impl<'de> Visitor<'de> for ObjectVisitor {
            type Value = Members<'de>;
            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("a JSON object")
            }
            fn visit_map<M: MapAccess<'de>>(self, mut map: M) -> Result<Self::Value, M::Error> {
                let mut members = Vec::new();
                while let Some(pair) = map.next_entry()? {
                    members.push(pair);
                }
                Ok(Members(members))
            }
        }
        deserializer.deserialize_map(ObjectVisitor)
    }
}

pub(super) fn object(raw: &str) -> Result<Vec<Member<'_>>, CodecError> {
    let members: Members<'_> = serde_json::from_str(raw)?;
    let mut result = Vec::new();
    let mut previous_end = 1;
    for (name, value) in members.0 {
        if result.iter().any(|member: &Member<'_>| member.name == name) {
            return Err(CodecError(format!("duplicate JSON member: {name}")));
        }
        // Borrowed RawValue points into this validated input, so offsets refer to
        // the original bytes, not a second serialization with different spelling.
        let start = value.get().as_ptr() as usize - raw.as_ptr() as usize;
        let end = start + value.get().len();
        let key_start = previous_end
            + raw[previous_end..start]
                .find('"')
                .ok_or_else(|| CodecError("missing object key".into()))?;
        result.push(Member {
            name,
            value,
            key_start,
            value_range: start..end,
        });
        previous_end = end;
    }
    Ok(result)
}

pub(super) fn field<'a>(members: &[Member<'a>], name: &str) -> Result<&'a RawValue, CodecError> {
    optional_field(members, name).ok_or_else(|| CodecError(format!("missing JSON member: {name}")))
}

fn optional_field<'a>(members: &[Member<'a>], name: &str) -> Option<&'a RawValue> {
    members
        .iter()
        .find(|member| member.name == name)
        .map(|member| member.value)
}

fn kind(members: &[Member<'_>]) -> Result<Option<String>, CodecError> {
    optional_field(members, "type")
        .map(|value| {
            let value: Value = serde_json::from_str(value.get())?;
            Ok(value.as_str().map(str::to_owned))
        })
        .transpose()
        .map(Option::flatten)
}

fn replace_value(raw: &str, old: &RawValue, new: &str) -> String {
    let start = old.get().as_ptr() as usize - raw.as_ptr() as usize;
    let mut output = raw.to_owned();
    output.replace_range(start..start + old.get().len(), new);
    output
}

fn remove_cache_control(raw: &str) -> Result<String, CodecError> {
    let members = object(raw)?;
    let Some(index) = members
        .iter()
        .position(|member| member.name == "cache_control")
    else {
        return Ok(raw.to_owned());
    };
    let member = &members[index];
    let range = if let Some(next) = members.get(index + 1) {
        member.key_start..next.key_start
    } else if index > 0 {
        let previous_end = members[index - 1].value_range.end;
        let comma = previous_end
            + raw[previous_end..member.key_start]
                .find(',')
                .ok_or_else(|| CodecError("missing object comma".into()))?;
        comma..member.value_range.end
    } else {
        member.key_start..member.value_range.end
    };
    let mut output = raw.to_owned();
    output.replace_range(range, "");
    Ok(output)
}

fn strip_blocks(raw: &str, nested: bool) -> Result<String, CodecError> {
    let blocks: Vec<&RawValue> = serde_json::from_str(raw)?;
    let mut output = raw.to_owned();
    for block in blocks.into_iter().rev() {
        let stripped = strip_block(block.get(), nested)?;
        let start = block.get().as_ptr() as usize - raw.as_ptr() as usize;
        output.replace_range(start..start + block.get().len(), &stripped);
    }
    Ok(output)
}

fn strip_block(raw: &str, nested: bool) -> Result<String, CodecError> {
    // Every top-level block owns a transport marker, even a future block type.
    // Only named nested block types own markers; arbitrary nested payloads and
    // tool input may contain user data named cache_control and must stay intact.
    if !raw.starts_with('{') {
        return Ok(raw.to_owned());
    }
    let members = object(raw)?;
    let block_kind = kind(&members)?;
    let recognized =
        !nested || matches!(block_kind.as_deref(), Some("text" | "image" | "document"));
    if !recognized {
        return Ok(raw.to_owned());
    }
    let mut output = raw.to_owned();
    if block_kind.as_deref() == Some("tool_result") {
        if let Some(content) = optional_field(&members, "content") {
            if content.get().starts_with('[') {
                output = replace_value(raw, content, &strip_blocks(content.get(), true)?);
            }
        }
    }
    // A signed block's cache_control member can move between requests too. Its
    // removal is the sole exception to signed byte preservation: delete only
    // that member and its separator, retaining every other byte verbatim.
    remove_cache_control(&output)
}

pub(super) fn strip_message(raw: &str) -> Result<String, CodecError> {
    let members = object(raw)?;
    let content = field(&members, "content")?;
    if content.get().starts_with('[') {
        Ok(replace_value(
            raw,
            content,
            &strip_blocks(content.get(), false)?,
        ))
    } else {
        Ok(raw.to_owned())
    }
}

pub(super) fn has_signed_blocks(raw: &str) -> Result<bool, CodecError> {
    let members = object(raw)?;
    let content = field(&members, "content")?;
    if !content.get().starts_with('[') {
        return Ok(false);
    }
    let blocks: Vec<&RawValue> = serde_json::from_str(content.get())?;
    for block in blocks {
        if block.get().starts_with('{')
            && matches!(
                kind(&object(block.get())?)?.as_deref(),
                Some("thinking" | "redacted_thinking")
            )
        {
            return Ok(true);
        }
    }
    Ok(false)
}

pub(super) fn mark_block(raw: &str, index: usize, policy: &Value) -> Result<String, CodecError> {
    let members = object(raw)?;
    let content = field(&members, "content")?;
    let blocks: Vec<&RawValue> = serde_json::from_str(content.get())?;
    let block = blocks
        .get(index)
        .ok_or_else(|| CodecError("cache block coordinate drift".into()))?;
    let fields = object(block.get())?;
    if !matches!(
        kind(&fields)?.as_deref(),
        Some("text" | "tool_use" | "tool_result")
    ) {
        return Err(CodecError("non-cacheable raw block selected".into()));
    }
    if optional_field(&fields, "cache_control").is_some() {
        return Err(CodecError("cache candidate already marked".into()));
    }
    let mut marked = block.get().to_owned();
    marked.insert_str(
        marked.len() - 1,
        &format!(",\"cache_control\":{}", serde_json::to_string(policy)?),
    );
    let start = block.get().as_ptr() as usize - raw.as_ptr() as usize;
    let mut output = raw.to_owned();
    output.replace_range(start..start + block.get().len(), &marked);
    Ok(output)
}

/// Replace one JSON string value inside a message, leaving every other byte as it was.
/// `path` names object members and array indices from the message root; the value at
/// its end must be a string. Only that value is re-encoded, so neighbouring signed
/// blocks keep their exact spelling.
pub(super) fn replace_string_at(
    raw: &str,
    path: &[super::PathStep<'_>],
    text: &str,
) -> Result<String, CodecError> {
    let Some((step, rest)) = path.split_first() else {
        let current: Value = serde_json::from_str(raw)?;
        if !current.is_string() {
            return Err(CodecError("edited value is not a string".into()));
        }
        return Ok(serde_json::to_string(text)?);
    };
    let child: &RawValue = match step {
        super::PathStep::Member(name) => field(&object(raw)?, name)?,
        super::PathStep::Index(index) => {
            let items: Vec<&RawValue> = serde_json::from_str(raw)?;
            items
                .get(*index)
                .copied()
                .ok_or_else(|| CodecError("edited block index out of range".into()))?
        }
    };
    let replaced = replace_string_at(child.get(), rest, text)?;
    Ok(replace_value(raw, child, &replaced))
}

fn admission_text(raw: &str, part_index: usize) -> Result<&RawValue, CodecError> {
    let members = object(raw)?;
    let content = field(&members, "content")?;
    if content.get().starts_with('"') {
        return if part_index == 0 {
            Ok(content)
        } else {
            Err(CodecError("scalar content index must be zero".into()))
        };
    }
    let blocks: Vec<&RawValue> = serde_json::from_str(content.get())?;
    let block = blocks
        .get(part_index)
        .ok_or_else(|| CodecError("admission part index out of range".into()))?;
    let fields = object(block.get())?;
    match kind(&fields)?.as_deref() {
        Some("text") => field(&fields, "text"),
        Some("tool_result") => {
            let content = field(&fields, "content")?;
            if content.get().starts_with('"') {
                return Ok(content);
            }
            let children: Vec<&RawValue> = serde_json::from_str(content.get())?;
            let values: Vec<Value> = children
                .iter()
                .map(|child| serde_json::from_str(child.get()))
                .collect::<Result<_, _>>()?;
            use cortexkit_role_llm_runner::tags::{self, ToolResultBlock};
            let blocks: Vec<_> = values
                .iter()
                .map(|child| {
                    ToolResultBlock::Text(if child["type"] == "text" {
                        child["text"].as_str().unwrap_or_default()
                    } else {
                        ""
                    })
                })
                .collect();
            let index = tags::numbered_block_index(&blocks)
                .ok_or_else(|| CodecError("tool result has no text carrier".into()))?;
            // A malformed text field is not an empty text block. Preserve the
            // codec's refusal instead of silently skipping it to a later carrier.
            if values[..=index]
                .iter()
                .any(|child| child["type"] == "text" && !child["text"].is_string())
            {
                return Err(CodecError("admission text carrier is not a string".into()));
            }
            field(&object(children[index].get())?, "text")
        }
        _ => Err(CodecError("admission part has no text carrier".into())),
    }
}

pub(super) fn splice_admission_tag(
    raw: &str,
    part_index: usize,
    number: u64,
) -> Result<String, CodecError> {
    let text = admission_text(raw, part_index)?;
    if !text.get().starts_with('"') {
        return Err(CodecError("admission text carrier is not a string".into()));
    }
    // This RawValue borrows the source, so the opening quote's offset stays in
    // the original byte coordinates even when earlier fields contain UTF-8.
    let insertion = text.get().as_ptr() as usize - raw.as_ptr() as usize + 1;
    let tag = format!("§{number}§ ");
    let mut output = raw.to_owned();
    output.insert_str(insertion, &tag);
    Ok(output)
}

/// Insert `label` as a text block at the start of the content array of the tool
/// result at `part_index`, before its media, keeping every other byte. The block is
/// new bytes; nothing the result already held is re-encoded or moved.
pub(super) fn splice_image_label(
    raw: &str,
    part_index: usize,
    label: &str,
) -> Result<String, CodecError> {
    let members = object(raw)?;
    let content = field(&members, "content")?;
    if !content.get().starts_with('[') {
        return Err(CodecError("image label needs block content".into()));
    }
    let blocks: Vec<&RawValue> = serde_json::from_str(content.get())?;
    let block = blocks
        .get(part_index)
        .ok_or_else(|| CodecError("image label part index out of range".into()))?;
    let fields = object(block.get())?;
    if kind(&fields)?.as_deref() != Some("tool_result") {
        return Err(CodecError("image label target is not a tool result".into()));
    }
    let children = field(&fields, "content")?;
    if !children.get().starts_with('[') {
        return Err(CodecError("image label target holds no images".into()));
    }
    let items: Vec<&RawValue> = serde_json::from_str(children.get())?;
    if items.is_empty() {
        return Err(CodecError("image label target holds no images".into()));
    }
    // The array borrows the source, so its opening bracket's offset is in the
    // original byte coordinates.
    let insertion = children.get().as_ptr() as usize - raw.as_ptr() as usize + 1;
    // Spelled by hand so `type` comes first, as Claude Code writes its own blocks.
    let block = format!(
        r#"{{"type":"text","text":{}}},"#,
        serde_json::to_string(label)?
    );
    let mut output = raw.to_owned();
    output.insert_str(insertion, &block);
    Ok(output)
}
