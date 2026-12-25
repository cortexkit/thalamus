//! Messages as builds of OpenCode 2 before 2.1 stored them, in the form that 2.6.7 has.
//!
//! OpenCode never rewrites such rows. It changes them each time it reads them, and a chat that is
//! imported gets the same changes once: some members have another name, and what a compaction
//! kept word for word lies in its metadata. The build that npm's `@opencode-ai/cli` still installs
//! writes this older form for every chat that it converts from OpenCode 1.

use std::borrow::Cow;

use serde_json::{json, Map, Value};

type Object = Map<String, Value>;

/// `message`, one message in OpenCode's public form, as OpenCode 2.6.7 reads it. A message that
/// already has today's form keeps its bytes. `None` when it isn't a JSON object.
pub(super) fn todays_form(message: &str) -> Option<Cow<'_, str>> {
    let before: Object = serde_json::from_str(message).ok()?;
    let mut object = before.clone();
    match object.get("type").and_then(Value::as_str) {
        Some("assistant") => {
            rename(&mut object, "providerState", "native");
            if let Some(Value::Array(content)) = object.get_mut("content") {
                content.iter_mut().for_each(part);
            }
        }
        Some("compaction") => compaction(&mut object),
        _ => {}
    }
    if object == before {
        return Some(message.into());
    }
    serde_json::to_string(&object).ok().map(Cow::Owned)
}

/// What stands under `to` already wins over the older name's value.
fn rename(object: &mut Object, from: &str, to: &str) {
    if let Some(value) = object.remove(from) {
        object.entry(to).or_insert(value);
    }
}

fn part(part: &mut Value) {
    let Some(part) = part.as_object_mut() else {
        return;
    };
    match part.get("type").and_then(Value::as_str) {
        Some("text" | "reasoning") => rename(part, "state", "native"),
        Some("tool") => {
            rename(part, "providerState", "native");
            if let Some(Value::Object(result)) = part.remove("providerResultState") {
                let native = part.entry("native").or_insert_with(|| json!({}));
                if !native.is_object() {
                    *native = json!({});
                }
                native.as_object_mut().expect("made one").extend(result);
            }
        }
        _ => {}
    }
}

fn compaction(message: &mut Object) {
    rename(message, "providerState", "native");
    if let Some(Value::String(recent)) = message.remove("recent") {
        if !recent.is_empty() {
            let metadata = message.entry("metadata").or_insert_with(|| json!({}));
            if !metadata.is_object() {
                *metadata = json!({});
            }
            let metadata = metadata.as_object_mut().expect("made one");
            metadata.entry("recent").or_insert(recent.into());
        }
    }
    if let Some(Value::Object(mut context)) = message.remove("providerContext") {
        let mut native = Map::new();
        if let Some(mut messages) = context.remove("messages") {
            for message in messages.as_array_mut().into_iter().flatten() {
                let content = message.get_mut("content").and_then(Value::as_array_mut);
                content.into_iter().flatten().for_each(media);
            }
            native.insert("messages".into(), messages);
        }
        message.insert("native".into(), native.into());
    }
}

fn media(part: &mut Value) {
    let Some(part) = part.as_object_mut() else {
        return;
    };
    let old = part.get("type") == Some(&json!("media"))
        && !part.contains_key("media")
        && part.get("data").is_some_and(Value::is_string);
    if old {
        let mut source = json!({"type": "base64", "data": part.remove("data")});
        if let Some(kind) = part.remove("mediaType") {
            source["mediaType"] = kind;
        }
        part.insert("media".into(), json!({ "source": source }));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn read(message: Value) -> Value {
        let text = message.to_string();
        serde_json::from_str(&todays_form(&text).unwrap()).unwrap()
    }

    /// The expected values are what OpenCode 2.6.7's own function gives for the same messages.
    #[test]
    fn an_older_message_is_read_as_opencode_reads_it() {
        let older = json!({"id": "m", "type": "assistant", "providerState": {"a": 1}, "content": [
            {"type": "text", "text": "t", "state": {"b": 1}},
            {"type": "reasoning", "text": "r", "state": {"c": 1}, "native": {"d": 1}},
            {"type": "tool", "id": "c1", "providerState": {"e": 1}, "providerResultState": {"f": 1},
             "state": {"status": "completed"}},
            {"type": "tool", "id": "c2", "providerResultState": null, "state": {"status": "error"}},
            "no object",
        ]});
        assert_eq!(
            read(older),
            json!({"id": "m", "type": "assistant", "native": {"a": 1}, "content": [
                {"type": "text", "text": "t", "native": {"b": 1}},
                {"type": "reasoning", "text": "r", "native": {"d": 1}},
                {"type": "tool", "id": "c1", "native": {"e": 1, "f": 1},
                 "state": {"status": "completed"}},
                {"type": "tool", "id": "c2", "state": {"status": "error"}},
                "no object",
            ]})
        );
    }

    #[test]
    fn an_older_compaction_keeps_its_summary_and_its_recent_words() {
        let compaction = |members: Value| {
            let mut message = json!({"id": "m", "type": "compaction", "summary": "s"});
            let members = members.as_object().unwrap().clone();
            message.as_object_mut().unwrap().extend(members);
            message
        };
        for (older, now) in [
            (json!({"recent": ""}), json!({})),
            (json!({"recent": null}), json!({})),
            (
                json!({"recent": "tail"}),
                json!({"metadata": {"recent": "tail"}}),
            ),
            (
                json!({"recent": "tail", "metadata": {"recent": "own", "x": 1}}),
                json!({"metadata": {"recent": "own", "x": 1}}),
            ),
            (
                json!({"providerContext": {"messages": [{"role": "user", "content": [
                    {"type": "media", "mediaType": "image/png", "data": "AA==", "id": "p"}]}]}}),
                json!({"native": {"messages": [{"role": "user", "content": [
                    {"type": "media", "id": "p", "media": {"source":
                        {"type": "base64", "data": "AA==", "mediaType": "image/png"}}}]}]}}),
            ),
        ] {
            assert_eq!(read(compaction(older)), compaction(now));
        }
    }

    #[test]
    fn todays_messages_keep_their_bytes() {
        for text in [
            r#"{"type":"user", "text":"my state and providerState", "state":{"a":1}}"#,
            r#"{"cost":1.0,"type":"assistant","content":[{"type":"text","text":"x","native":{}}]}"#,
            r#"{"type":"compaction","summary":"s","metadata":{"recent":"tail"}}"#,
        ] {
            assert!(matches!(todays_form(text), Some(Cow::Borrowed(same)) if same == text));
        }
        for text in ["[]", "no JSON"] {
            assert!(todays_form(text).is_none());
        }
    }
}
