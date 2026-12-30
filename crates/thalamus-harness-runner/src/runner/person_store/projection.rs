//! Encode the public message schema in its field order, leaving opaque maps (tool arguments,
//! provider replay data and metadata) in their stored order and number representation.

use super::{layout::Layout, media, MediaError};
use base64::{engine::general_purpose::STANDARD, Engine};
use rusqlite::Connection;
use serde::{de, Deserialize};
use serde_json::value::RawValue;
use std::borrow::Cow;
use std::collections::HashMap;

pub(super) enum Failure {
    Shape(String),
    Storage(crate::Error),
    Media(MediaError),
}

type Result<T> = std::result::Result<T, Failure>;

fn shape(detail: impl Into<String>) -> Failure {
    Failure::Shape(detail.into())
}

type Fields<'a> = HashMap<String, Cow<'a, str>>;

fn object(text: &str) -> Result<Fields<'_>> {
    let fields = serde_json::from_str::<HashMap<String, &RawValue>>(text)
        .map_err(|_| shape("expected an object"))?;
    Ok(fields
        .into_iter()
        .map(|(key, value)| (key, Cow::Borrowed(value.get())))
        .collect())
}

fn string(text: &str) -> Result<String> {
    serde_json::from_str(text).map_err(|_| shape("expected a string"))
}

fn text(value: &str) -> String {
    serde_json::to_string(value).expect("a string encodes as JSON")
}

fn get<'a>(fields: &'a Fields<'_>, key: &str) -> Result<&'a str> {
    fields
        .get(key)
        .map(|field| field.as_ref())
        .ok_or_else(|| shape(format!("missing {key}")))
}

fn rename(fields: &mut Fields<'_>, old: &str, new: &str) {
    if let Some(value) = fields.remove(old) {
        fields.entry(new.to_owned()).or_insert(value);
    }
}

fn encode(fields: &Fields<'_>, keys: &str) -> Result<String> {
    let mut result = String::from("{");
    for key in keys.split_ascii_whitespace() {
        let (key, optional) = key
            .strip_suffix('?')
            .map_or((key, false), |key| (key, true));
        let (key, shape_code) = key.split_once(':').unwrap_or((key, ""));
        let field = match fields.get(key) {
            Some(field) => field,
            None if optional => continue,
            None => return Err(shape(format!("missing {key}"))),
        };
        let valid = match shape_code {
            "s" => field.starts_with('"'),
            "n" => field.starts_with(|c: char| c == '-' || c.is_ascii_digit()),
            "o" => field.starts_with('{'),
            "a" => field.starts_with('['),
            "b" => matches!(field.as_ref(), "true" | "false"),
            _ => true,
        };
        if !valid {
            return Err(shape(format!("invalid {key}")));
        }
        if result.len() > 1 {
            result.push(',');
        }
        result.push_str(&text(key));
        result.push(':');
        result.push_str(field);
    }
    result.push('}');
    Ok(result)
}

fn array(raw: &str, mut item: impl FnMut(&str) -> Result<String>) -> Result<String> {
    let values =
        serde_json::from_str::<Vec<&RawValue>>(raw).map_err(|_| shape("expected an array"))?;
    let mut result = String::from("[");
    for (i, value) in values.iter().enumerate() {
        if i != 0 {
            result.push(',');
        }
        result.push_str(&item(value.get())?);
    }
    result.push(']');
    Ok(result)
}

fn update(
    fields: &mut Fields<'_>,
    key: &str,
    f: impl FnOnce(&str) -> Result<String>,
) -> Result<()> {
    if let Some(raw) = fields.get_mut(key) {
        *raw = Cow::Owned(f(raw)?);
    }
    Ok(())
}

fn ordered(fields: &mut Fields<'_>, key: &str, keys: &str) -> Result<()> {
    update(fields, key, |raw| encode(&object(raw)?, keys))
}

fn error(raw: &str) -> Result<String> {
    let mut fields = object(raw)?;
    ordered(&mut fields, "response", "body:s")?;
    encode(
        &fields,
        "type:s message:s status:n? response:o? retryAfterMs:n?",
    )
}

fn tokens(raw: &str) -> Result<String> {
    let mut fields = object(raw)?;
    ordered(&mut fields, "cache", "read:n write:n")?;
    encode(&fields, "input:n output:n reasoning:n cache:o")
}

const MODEL: &str = "id:s providerID:s variant:s?";

pub(super) fn message(conn: &Connection, layout: &Layout, kind: &str, raw: &str) -> Result<String> {
    let mut fields = object(raw)?;
    let keys = match kind {
        "user" => {
            update(&mut fields, "files", |raw| {
                array(raw, |file| user_file(conn, layout, file))
            })?;
            for (key, fields_for_item) in [
                ("agents", "name mention?"),
                ("skills", "id name text? mention?"),
            ] {
                update(&mut fields, key, |raw| {
                    array(raw, |raw| {
                        let mut fields = object(raw)?;
                        ordered(&mut fields, "mention", "start end text")?;
                        encode(&fields, fields_for_item)
                    })
                })?;
            }
            "id metadata:o? time text:s files? agents? skills? type"
        }
        "assistant" => {
            rename(&mut fields, "providerState", "native");
            update(&mut fields, "content", |raw| {
                array(raw, |part| assistant_part(conn, layout, part))
            })?;
            ordered(&mut fields, "snapshot", "start? end? files?")?;
            ordered(&mut fields, "model", MODEL)?;
            update(&mut fields, "tokens", tokens)?;
            update(&mut fields, "error", error)?;
            update(&mut fields, "retry", |raw| {
                let mut fields = object(raw)?;
                update(&mut fields, "error", error)?;
                encode(&fields, "attempt at error")
            })?;
            "id metadata:o? time type agent:s model credentialID:s? content:a snapshot? finish:s? rawFinish:s? native:o? cost:n? tokens? error? retry?"
        }
        "agent-switched" => "id metadata:o? time type agent:s previous:s?",
        "model-switched" => {
            ordered(&mut fields, "model", MODEL)?;
            ordered(&mut fields, "previous", MODEL)?;
            "id metadata:o? time type model previous?"
        }
        "location-switched" => {
            ordered(&mut fields, "location", "directory")?;
            update(&mut fields, "previous", |raw| {
                let mut fields = object(raw)?;
                ordered(&mut fields, "location", "directory")?;
                encode(&fields, "location projectID? subpath?")
            })?;
            "id metadata:o? time type projectID:s? subpath:s? location previous?"
        }
        "synthetic" => "id metadata:o? time text:s description:s? type",
        "system" => "id metadata:o? time type text:s description:s?",
        "skill" => "id metadata:o? time type skill:s name:s text:s",
        "shell" => {
            ordered(&mut fields, "output", "output cursor size truncated")?;
            "id metadata:o? time type shellID:s command:s status:s exit:n? output?"
        }
        "idle" => {
            update(&mut fields, "error", error)?;
            "id metadata:o? time type outcome:s error?"
        }
        "compaction" => {
            rename(&mut fields, "providerState", "native");
            legacy_compaction(&mut fields)?;
            ordered(&mut fields, "model", MODEL)?;
            update(&mut fields, "tokens", tokens)?;
            update(&mut fields, "error", error)?;
            match string(get(&fields, "status")?)?.as_str() {
                "running" => "type id metadata:o? time status reason:s summary:s",
                "completed" => "type id metadata:o? time status reason:s model? credentialID:s? native:o? summary:s cost:n? tokens?",
                "failed" => "type id metadata:o? time status reason:s error cost:n? tokens?",
                status => return Err(shape(format!("unknown compaction status {status}"))),
            }
        }
        _ => return Err(shape("unknown message type")),
    };
    let time = match kind {
        "assistant" => "created:n firstToken:n? streamed:n? completed:n?",
        "shell" => "created:n completed:n?",
        _ => "created:n",
    };
    ordered(&mut fields, "time", time)?;
    encode(&fields, keys)
}

fn assistant_part(conn: &Connection, layout: &Layout, raw: &str) -> Result<String> {
    let mut fields = object(raw)?;
    let keys = match string(get(&fields, "type")?)?.as_str() {
        "text" => {
            rename(&mut fields, "state", "native");
            "type text:s native:o?"
        }
        "reasoning" => {
            rename(&mut fields, "state", "native");
            ordered(&mut fields, "time", "created:n completed:n?")?;
            "type text:s native:o? time?"
        }
        "tool" => {
            rename(&mut fields, "providerState", "native");
            if let Some(raw) = fields.remove("providerResultState") {
                if object(&raw).is_ok() {
                    update(&mut fields, "native", |before| merge(before, &raw))?;
                    if !fields.contains_key("native") {
                        fields.insert("native".into(), Cow::Owned(raw.into_owned()));
                    }
                }
            }
            ordered(&mut fields, "time", "created:n ran:n? completed:n?")?;
            update(&mut fields, "state", |raw| tool_state(conn, layout, raw))?;
            "type id:s name:s executed:b? native:o? state time"
        }
        kind => return Err(shape(format!("unknown assistant part {kind}"))),
    };
    encode(&fields, keys)
}

fn tool_state(conn: &Connection, layout: &Layout, raw: &str) -> Result<String> {
    let mut fields = object(raw)?;
    let keys = match string(get(&fields, "status")?)?.as_str() {
        "streaming" => "status input:s",
        "running" => "status input:o metadata:o data?",
        "completed" => "status input:o content:a metadata:o?",
        "error" => "status input:o error content:a? metadata:o?",
        status => return Err(shape(format!("unknown tool status {status}"))),
    };
    update(&mut fields, "content", |raw| {
        array(raw, |item| tool_item(conn, layout, item))
    })?;
    update(&mut fields, "error", error)?;
    encode(&fields, keys)
}

fn user_file(conn: &Connection, layout: &Layout, raw: &str) -> Result<String> {
    let mut fields = object(raw)?;
    if let Some(uri) = fields.remove("uri") {
        let uri = string(&uri)?;
        let data = match media::base64(conn, layout, &uri)? {
            Some(data) => data,
            None => {
                let mime = string(get(&fields, "mime")?)?;
                let name = fields.get("name").map(|raw| string(raw)).transpose()?;
                fields.insert("mime".into(), Cow::Borrowed("\"text/plain\""));
                STANDARD.encode(media::unavailable(&mime, name.as_deref()))
            }
        };
        fields.insert("data".into(), Cow::Owned(text(&data)));
    }
    ordered(&mut fields, "source", "type uri?")?;
    ordered(&mut fields, "mention", "start end text")?;
    encode(
        &fields,
        "data:s mime:s source name:s? description:s? mention?",
    )
}

fn tool_item(conn: &Connection, layout: &Layout, raw: &str) -> Result<String> {
    let mut fields = object(raw)?;
    match string(get(&fields, "type")?)?.as_str() {
        "text" => encode(&fields, "type text:s"),
        "file" => {
            let uri = string(get(&fields, "uri")?)?;
            if uri.starts_with("media:") {
                let mime = string(get(&fields, "mime")?)?;
                let data = media::base64(conn, layout, &uri)?;
                match data {
                    Some(data) => {
                        fields.insert(
                            "uri".into(),
                            Cow::Owned(text(&format!("data:{mime};base64,{data}"))),
                        );
                    }
                    None => {
                        let name = fields.get("name").map(|raw| string(raw)).transpose()?;
                        let text = text(&media::unavailable(&mime, name.as_deref()));
                        return Ok(format!(r#"{{"type":"text","text":{text}}}"#));
                    }
                }
            }
            encode(&fields, "type uri:s mime:s name:s?")
        }
        kind => Err(shape(format!("unknown tool result content {kind}"))),
    }
}

#[derive(Default)]
struct Members<'a>(Vec<(String, &'a RawValue)>);

impl<'de> Deserialize<'de> for Members<'de> {
    fn deserialize<D: de::Deserializer<'de>>(
        deserializer: D,
    ) -> std::result::Result<Self, D::Error> {
        struct Visitor;
        impl<'de> de::Visitor<'de> for Visitor {
            type Value = Members<'de>;
            fn expecting(&self, out: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                out.write_str("a JSON object")
            }
            fn visit_map<M: de::MapAccess<'de>>(
                self,
                mut map: M,
            ) -> std::result::Result<Self::Value, M::Error> {
                let mut items = Vec::new();
                while let Some(entry) = map.next_entry()? {
                    items.push(entry);
                }
                Ok(Members(items))
            }
        }
        deserializer.deserialize_map(Visitor)
    }
}

/// A pair of old provider payloads merges with the usual object spread order:
/// keys from the first object stay in place, even when the second gives a new value.
fn merge(before: &str, after: &str) -> Result<String> {
    let Members(mut members) = serde_json::from_str(before).unwrap_or_default();
    let Members(other) = serde_json::from_str(after).map_err(|_| shape("expected an object"))?;
    for (key, value) in other {
        if let Some((_, existing)) = members.iter_mut().find(|(name, _)| *name == key) {
            *existing = value;
        } else {
            members.push((key, value));
        }
    }
    // JSON.stringify prints integer property names first, regardless of insertion order.
    members.sort_by_key(|(key, _)| {
        key.parse::<u32>()
            .ok()
            .filter(|value| &value.to_string() == key)
            .unwrap_or(u32::MAX)
    });
    Ok(format!(
        "{{{}}}",
        members
            .into_iter()
            .map(|(key, value)| { format!("{}:{}", text(&key), value.get()) })
            .collect::<Vec<_>>()
            .join(",")
    ))
}

fn legacy_compaction(fields: &mut Fields<'_>) -> Result<()> {
    if let Some(raw) = fields.remove("recent") {
        if let Ok(recent) = string(&raw) {
            if !recent.is_empty() {
                let before = format!(r#"{{"recent":{}}}"#, text(&recent));
                let metadata = fields.get("metadata").map_or("{}", |value| value.as_ref());
                let metadata = merge(&before, metadata).unwrap_or(before);
                fields.insert("metadata".into(), Cow::Owned(metadata));
            }
        }
    }
    if let Some(raw) = fields.remove("providerContext") {
        if let Ok(mut context) = object(&raw) {
            update(&mut context, "messages", |raw| {
                if raw.starts_with('[') {
                    array(raw, legacy_window_message)
                } else {
                    Ok(raw.into())
                }
            })?;
            let native = encode(&context, "messages?")?;
            fields.insert("native".into(), Cow::Owned(native));
        }
    }
    Ok(())
}

fn legacy_window_message(raw: &str) -> Result<String> {
    let Ok(Members(fields)) = serde_json::from_str::<Members<'_>>(raw) else {
        return Ok(raw.into());
    };
    let Some((_, content)) = fields
        .iter()
        .find(|(name, raw)| name == "content" && raw.get().starts_with('['))
    else {
        return Ok(raw.into());
    };
    let content = array(content.get(), legacy_window_part)?;
    Ok(format!(
        "{{{}}}",
        fields
            .into_iter()
            .map(|(key, value)| {
                let value = if key == "content" {
                    content.as_str()
                } else {
                    value.get()
                };
                format!("{}:{value}", text(&key))
            })
            .collect::<Vec<_>>()
            .join(",")
    ))
}

fn legacy_window_part(raw: &str) -> Result<String> {
    let Ok(Members(fields)) = serde_json::from_str::<Members<'_>>(raw) else {
        return Ok(raw.into());
    };
    let get = |key| {
        fields
            .iter()
            .find(|(name, _)| name == key)
            .map(|(_, raw)| raw.get())
    };
    let Some(data) = get("data").filter(|raw| raw.starts_with('"')) else {
        return Ok(raw.into());
    };
    if get("type") != Some("\"media\"") || get("media").is_some() {
        return Ok(raw.into());
    }
    let mut members = fields
        .iter()
        .filter(|(key, _)| !matches!(key.as_str(), "mediaType" | "data"))
        .map(|(key, raw)| format!("{}:{}", text(key), raw.get()))
        .collect::<Vec<_>>();
    let mime = get("mediaType").map_or_else(String::new, |mime| format!(r#","mediaType":{mime}"#));
    members.push(format!(
        r#""media":{{"source":{{"type":"base64","data":{data}{mime}}}}}"#
    ));
    Ok(format!("{{{}}}", members.join(",")))
}
