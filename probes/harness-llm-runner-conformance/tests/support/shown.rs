//! The part numbers a session's model requests showed, read from the requests themselves
//! as the scripted model received them. The Thalamus plugin writes a shown number as the
//! prefix `§N§ ` at the start of a part's text: a user message's text, an assistant text
//! item, or a tool call's result (which carries the number of the assistant tool item
//! that made the call). A number is attributed to a stored OpenCode 2 part by what the
//! request shows it on: a tool result by its call id, a text by the stored text it shows.
//! Nothing here recomputes a number from positions or keys.
use serde_json::Value;

/// One number a request showed: the number, the call id when it was shown on a tool
/// result, and the text after the prefix.
#[derive(Debug, PartialEq)]
pub struct Shown {
    pub number: u64,
    pub call: Option<String>,
    pub text: String,
}

/// `text` without its leading `§N§ `, and `N`, when it starts with one.
fn prefix(text: &str) -> Option<(u64, &str)> {
    let rest = text.strip_prefix('§')?;
    let end = rest.find('§')?;
    let digits = &rest[..end];
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let number = digits.parse().ok()?;
    let after = rest[end..].strip_prefix('§')?.strip_prefix(' ')?;
    Some((number, after))
}

/// Every number `request` shows, in the order it appears. A tool result is the object
/// naming its call: `tool_call_id` (OpenAI chat) or `tool_use_id` (Anthropic messages).
pub fn shown(request: &Value) -> Vec<Shown> {
    fn walk(value: &Value, call: Option<&str>, out: &mut Vec<Shown>) {
        match value {
            Value::String(text) => {
                if let Some((number, text)) = prefix(text) {
                    out.push(Shown {
                        number,
                        call: call.map(str::to_owned),
                        text: text.to_owned(),
                    });
                }
            }
            Value::Array(items) => {
                for item in items {
                    walk(item, call, out);
                }
            }
            Value::Object(fields) => {
                let call = fields
                    .get("tool_call_id")
                    .or_else(|| fields.get("tool_use_id"))
                    .and_then(Value::as_str)
                    .or(call);
                for field in fields.values() {
                    walk(field, call, out);
                }
            }
            _ => {}
        }
    }
    let mut out = Vec::new();
    walk(request, None, &mut out);
    out
}

/// The number the latest of `requests` (oldest first) showed for part `part` of stored
/// OpenCode 2 message `message`: an assistant row's `content` item by its decimal index
/// (a tool item by its call id, a text item by its text), a user row's `text`, or a user
/// row's text file `file:<i>`, by the file's own text. `None` when no request showed it.
pub fn number(requests: &[Value], message: &Value, part: &str) -> Option<u64> {
    let target = if message["type"] == "assistant" {
        let item = &message["content"][part.parse::<usize>().ok()?];
        match item["type"].as_str()? {
            "tool" => Target::Call(item["id"].as_str()?),
            "text" => Target::Text(item["text"].as_str()?),
            _ => return None,
        }
    } else if part == "text" {
        Target::Text(message["text"].as_str()?)
    } else {
        let index = part.strip_prefix("file:")?;
        // OpenCode sends a text file as text of its own, a line naming the file and then
        // the file's text, which the number prefix goes in front of.
        use base64::Engine as _;
        let file = &message["files"][index.parse::<usize>().ok()?];
        if file["mime"] != "text/plain" {
            return None;
        }
        let data = base64::engine::general_purpose::STANDARD
            .decode(file["data"].as_str()?)
            .ok()?;
        Target::Attached(String::from_utf8(data).ok()?)
    };
    latest(requests, &target)
}

/// What a request shows a part's number on.
enum Target<'a> {
    Call(&'a str),
    Text(&'a str),
    Attached(String),
}

/// The number the latest of `requests` (oldest first) showed on `target`.
fn latest(requests: &[Value], target: &Target) -> Option<u64> {
    requests.iter().rev().find_map(|request| {
        shown(request)
            .into_iter()
            .find(|shown| match target {
                Target::Call(id) => shown.call.as_deref() == Some(*id),
                Target::Text(text) => {
                    shown.call.is_none() && shown.text.trim_end() == text.trim_end()
                }
                Target::Attached(text) => {
                    shown.call.is_none()
                        && shown.text.contains("Attached file: ")
                        && shown.text.trim_end().ends_with(text.trim_end())
                }
            })
            .map(|shown| shown.number)
    })
}

/// [`number`] for a message of a Claude Code session, an Anthropic message
/// (`{role, content}`): its text blocks are found by their text and a `tool_result` block by
/// its call's id, each part named by its position as the kit reads it. `None` also for a
/// `tool_use` block, whose number the request shows on the call's result.
pub fn anthropic_number(requests: &[Value], message: &Value, part: &str) -> Option<u64> {
    let index = part.parse::<usize>().ok()?;
    let target = match &message["content"] {
        Value::String(text) if index == 0 => Target::Text(text),
        Value::Array(blocks) => {
            let block = blocks.get(index)?;
            match block["type"].as_str()? {
                "text" => Target::Text(block["text"].as_str()?),
                "tool_result" => Target::Call(block["tool_use_id"].as_str()?),
                _ => return None,
            }
        }
        _ => return None,
    };
    latest(requests, &target)
}

/// [`number`] for an entry of a Pi journal: a user's or the model's text by its text, and a
/// `toolResult` entry by its call's id. Pi's requests show a result's number at the start of
/// its first part.
pub fn pi_number(requests: &[Value], entry: &Value, part: &str) -> Option<u64> {
    let index = part.parse::<usize>().ok()?;
    let message = &entry["message"];
    let target = match (&message["role"], &message["content"]) {
        (Value::String(role), _) if role == "toolResult" => {
            if index > 0 {
                return None;
            }
            Target::Call(message["toolCallId"].as_str()?)
        }
        (_, Value::String(text)) if index == 0 => Target::Text(text),
        (_, Value::Array(blocks)) => Target::Text(blocks.get(index)?["text"].as_str()?),
        _ => return None,
    };
    latest(requests, &target)
}

/// Whether no request of `requests` showed any part of stored OpenCode 2 message
/// `message`, as for a run's final reply, which only the next request would show.
pub fn unshown(requests: &[Value], message: &Value) -> bool {
    let parts: Vec<String> = if message["type"] == "assistant" {
        (0..message["content"].as_array().map_or(0, Vec::len))
            .map(|index| index.to_string())
            .collect()
    } else {
        vec!["text".to_owned()]
    };
    parts
        .iter()
        .all(|part| number(requests, message, part).is_none())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn prefixes_are_read_only_at_the_start_and_in_their_exact_form() {
        assert_eq!(prefix("§12§ hello"), Some((12, "hello")));
        assert_eq!(prefix("§0§ "), Some((0, "")));
        for text in ["hello §1§ x", "§§ x", "§1§x", "§a§ x", "[dropped §4§]"] {
            assert_eq!(prefix(text), None, "{text}");
        }
    }

    #[test]
    fn numbers_are_attributed_by_call_id_and_by_stored_text() {
        let openai = json!({"model": "script-0", "messages": [
            {"role": "system", "content": "§9§ text that matches no stored part"},
            {"role": "user", "content": "§1§ user-marker"},
            {"role": "assistant", "content": "§2§ thinking aloud",
                "tool_calls": [{"id": "call-a", "function": {"name": "conformance_echo", "arguments": "{}"}}]},
            {"role": "tool", "tool_call_id": "call-a", "content": "§3§ tool-marker"},
        ]});
        let anthropic = json!({"model": "script-0", "messages": [
            {"role": "user", "content": [{"type": "text", "text": "§1§ user-marker"}]},
            {"role": "assistant", "content": [{"type": "text", "text": "§2§ thinking aloud"},
                {"type": "tool_use", "id": "call-a", "name": "conformance_echo", "input": {}}]},
            {"role": "user", "content": [{"type": "tool_result", "tool_use_id": "call-a",
                "content": [{"type": "text", "text": "§7§ tool-marker"}]}]},
        ]});
        let user = json!({"id": "msg_u", "type": "user", "text": "user-marker"});
        let assistant = json!({"id": "msg_a", "type": "assistant", "content": [
            {"type": "text", "text": "thinking aloud"},
            {"type": "tool", "id": "call-a", "state": {"status": "completed"}},
            {"type": "reasoning", "text": "unnumbered"},
        ]});
        let requests = vec![openai.clone()];
        assert_eq!(number(&requests, &user, "text"), Some(1));
        assert_eq!(number(&requests, &assistant, "0"), Some(2));
        assert_eq!(number(&requests, &assistant, "1"), Some(3));
        assert_eq!(number(&requests, &assistant, "2"), None);
        assert_eq!(number(&requests, &user, "file:0"), None);
        // The latest request that shows a part decides its number.
        let requests = vec![openai, anthropic];
        assert_eq!(number(&requests, &assistant, "1"), Some(7));
        assert_eq!(number(&requests, &user, "text"), Some(1));
        assert_eq!(number(&[], &user, "text"), None);
        // A reply no request has shown yet, and one a request did.
        let reply = json!({"id": "msg_r", "type": "assistant",
            "content": [{"type": "text", "text": "final words"}]});
        assert!(unshown(&requests, &reply));
        assert!(!unshown(&requests, &assistant));
    }

    /// Claude Code keeps a call's result in a message of its own, after the call's.
    #[test]
    fn a_claude_code_messages_numbers_are_found_by_block() {
        let requests = vec![json!({"messages": [
            {"role": "user", "content": "§1§ user-marker"},
            {"role": "assistant", "content": [{"type": "tool_use", "id": "call-a", "input": {}}]},
            {"role": "user", "content": [
                {"type": "tool_result", "tool_use_id": "call-a",
                    "content": [{"type": "text", "text": "§3§ tool-marker"}]},
                {"type": "text", "text": "§4§ a steer"}]},
        ]})];
        let number = |message: Value, part| anthropic_number(&requests, &message, part);
        let prompt = json!({"role": "user", "content": "user-marker"});
        assert_eq!(number(prompt.clone(), "0"), Some(1));
        assert_eq!(number(prompt, "1"), None);
        let results = json!({"role": "user", "content": [
            {"type": "tool_result", "tool_use_id": "call-a", "content": "tool-marker"},
            {"type": "text", "text": "a steer"}]});
        assert_eq!(number(results.clone(), "0"), Some(3));
        assert_eq!(number(results, "1"), Some(4));
        let call = json!({"role": "assistant", "content": [
            {"type": "tool_use", "id": "call-a", "input": {}}]});
        assert_eq!(number(call, "0"), None);
    }

    #[test]
    fn a_pi_entrys_numbers_are_found_by_call_and_text() {
        let requests = vec![json!({"messages": [
            {"role": "user", "content": [{"type": "text", "text": "§1§ user-marker"}]},
            {"role": "assistant", "content": "§2§ thinking aloud",
                "tool_calls": [{"id": "call-a", "function": {"arguments": "{}"}}]},
            {"role": "tool", "tool_call_id": "call-a", "content": "§3§ tool-marker"},
        ]})];
        let entry = |message: Value| json!({"type": "message", "id": "e", "message": message});
        let number = |message: Value, part| pi_number(&requests, &entry(message), part);
        let user = json!({"role": "user", "content": [{"type": "text", "text": "user-marker"}]});
        assert_eq!(number(user, "0"), Some(1));
        let reply = json!({"role": "assistant", "content": [
            {"type": "text", "text": "thinking aloud"},
            {"type": "toolCall", "id": "call-a", "arguments": {}}]});
        assert_eq!(number(reply.clone(), "0"), Some(2));
        assert_eq!(number(reply, "1"), None);
        let result = json!({"role": "toolResult", "toolCallId": "call-a",
            "content": [{"type": "text", "text": "tool-marker"}]});
        assert_eq!(number(result.clone(), "0"), Some(3));
        assert_eq!(number(result, "1"), None);
    }

    /// A user row's text file is shown as text of its own, after the row's text: a line
    /// naming the file, then the file's text. Its number is found by that text, and the
    /// row's own text keeps its own number even when both name the same marker.
    #[test]
    fn a_text_files_number_is_found_by_the_files_text() {
        use base64::Engine as _;
        let data = base64::engine::general_purpose::STANDARD.encode("attached note MARK");
        let user = json!({"id": "msg_u", "type": "user", "text": "person words MARK",
            "files": [{"mime": "text/plain", "name": "note.txt", "data": data}]});
        let request = json!({"model": "script-0", "messages": [{"role": "user", "content": [
            {"type": "text", "text": "§4§ person words MARK"},
            {"type": "text", "text": "§5§ \n\nAttached file: note.txt\n\nattached note MARK"},
        ]}]});
        let requests = vec![request];
        assert_eq!(number(&requests, &user, "text"), Some(4));
        assert_eq!(number(&requests, &user, "file:0"), Some(5));
        assert_eq!(number(&requests, &user, "file:1"), None);
        let mut image = user.clone();
        image["files"][0]["mime"] = json!("image/png");
        assert_eq!(number(&requests, &image, "file:0"), None);
    }
}
