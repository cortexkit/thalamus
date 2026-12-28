//! Another effort in the middle of a turn.
//!
//! Claude Code states a turn's effort among the messages, right behind the turn's prompt,
//! and the model follows the newest statement. It keeps that effort until the turn ends. When
//! the run takes another one before, the gateway adds a statement behind the newest tool
//! result. Each later request gets it at the same place, so the conversation before the change
//! keeps its bytes, and with them the provider's prompt cache.
//!
//! Claude Code doesn't know of these statements. It says nothing behind the next prompt when
//! that turn runs at the effort that Claude Code itself stated last, so the gateway states it
//! there.
use super::scan::{self, Edits, Malformed, Span};
use serde_json::json;
use sha2::{Digest, Sha256};

/// A statement that the gateway added, behind the message with the result of the call
/// `after`, or behind the prompt with this [`prompt_key`].
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Stated {
    pub after: String,
    pub effort: String,
}

/// What becomes of the statement behind the newest message of a request.
#[derive(Debug, PartialEq, Eq)]
pub enum Change {
    Add(Stated),
    /// The effort that was stated there never counted.
    Remove(String),
}

/// `body` with the statements `added` to earlier requests, and one more when the newest one
/// isn't `effort`, the effort that the request is to run at.
pub(super) fn state(
    body: &[u8],
    added: &[Stated],
    effort: Option<&str>,
) -> Result<(Vec<u8>, Option<Change>), Malformed> {
    let top = scan::object(body, &scan::root(body)?)?;
    let messages = match scan::member(&top, "messages") {
        Some(messages) if scan::is_array(body, &messages.value) => {
            scan::array(body, &messages.value)?
        }
        _ => return Ok((body.to_vec(), None)),
    };
    let read: Vec<Message> = messages
        .iter()
        .map(|span| Message::read(body, span))
        .collect::<Result<_, _>>()?;
    let newest = read.iter().rposition(|message| message.role != "system");
    let mut edits = Edits::default();
    let mut now: Option<String> = None;
    let mut change = None;
    for (at, message) in read.iter().enumerate() {
        if let Some(stated) = &message.effort {
            now = Some(stated.clone());
        }
        if message.role != "user" {
            continue;
        }
        let next = read.get(at + 1);
        // Claude Code's own statement stands there already.
        if next.is_some_and(|next| next.effort.is_some()) {
            continue;
        }
        let is_newest = Some(at) == newest;
        let key = match message.results.last() {
            Some(result) => result.clone(),
            None if is_newest || added.iter().any(|stated| stated.after.starts_with(PROMPT)) => {
                prompt_key(body, &messages, &read, at)?
            }
            None => continue,
        };
        let kept = added
            .iter()
            .find(|stated| stated.after == key || message.results.contains(&stated.after));
        let wanted = if is_newest {
            let wanted = effort.filter(|effort| now.as_deref().is_some_and(|now| now != *effort));
            change = match (wanted, kept) {
                (Some(effort), kept) if kept.is_none_or(|kept| kept.effort != effort) => {
                    Some(Change::Add(Stated {
                        after: kept.map_or(&key, |kept| &kept.after).clone(),
                        effort: effort.to_owned(),
                    }))
                }
                (None, Some(kept)) => Some(Change::Remove(kept.after.clone())),
                _ => None,
            };
            wanted
        } else {
            kept.map(|kept| kept.effort.as_str())
        };
        let Some(wanted) = wanted else {
            continue;
        };
        let statement = format!(r#""output_config":{{"effort":{}}}"#, json!(wanted));
        match next {
            Some(system) if system.role == "system" => {
                let close = messages[at + 1].end - 1;
                edits.replace(close..close, format!(",{statement}").into_bytes());
            }
            // A system message stands only before an answer or at the end.
            Some(user) if user.role != "assistant" => {
                change = None;
                continue;
            }
            _ => {
                let end = messages[at].end;
                let message = format!(r#",{{"role":"system","content":[],{statement}}}"#);
                edits.replace(end..end, message.into_bytes());
            }
        }
        now = Some(wanted.to_owned());
    }
    if edits.is_empty() {
        return Ok((body.to_vec(), change));
    }
    Ok((edits.apply(body)?, change))
}

const PROMPT: &str = "prompt ";

/// Names the prompt at `at` by its words and by the answer before it: the same words are often
/// sent twice in a chat. Claude Code gives its messages no ids.
fn prompt_key(
    body: &[u8],
    messages: &[Span],
    read: &[Message],
    at: usize,
) -> Result<String, Malformed> {
    let mut named = Sha256::new();
    let before = read[..at]
        .iter()
        .rposition(|message| message.role == "assistant");
    for one in before.into_iter().chain([at]) {
        for said in said(body, &messages[one])? {
            named.update(said);
            named.update([0]);
        }
        named.update([1]);
    }
    Ok(format!("{PROMPT}{:x}", named.finalize()))
}

/// The texts of a message and the ids of its calls, in order.
fn said(body: &[u8], message: &Span) -> Result<Vec<String>, Malformed> {
    let fields = scan::object(body, message)?;
    let Some(content) = scan::member(&fields, "content") else {
        return Ok(Vec::new());
    };
    if !scan::is_array(body, &content.value) {
        return Ok(scan::string(body, &content.value).into_iter().collect());
    }
    let mut said = Vec::new();
    for block in scan::array(body, &content.value)? {
        if !scan::is_object(body, &block) {
            continue;
        }
        let block = scan::object(body, &block)?;
        said.extend(["text", "id"].iter().find_map(|key| {
            scan::member(&block, key).and_then(|member| scan::string(body, &member.value))
        }));
    }
    Ok(said)
}

struct Message {
    role: String,
    /// The calls whose results a user message holds, in order.
    results: Vec<String>,
    /// The effort that a system message states.
    effort: Option<String>,
}

impl Message {
    fn read(body: &[u8], span: &Span) -> Result<Self, Malformed> {
        let mut message = Self {
            role: String::new(),
            results: Vec::new(),
            effort: None,
        };
        if !scan::is_object(body, span) {
            return Ok(message);
        }
        let fields = scan::object(body, span)?;
        let text = |fields: &[scan::Member], key: &str| {
            scan::member(fields, key).and_then(|member| scan::string(body, &member.value))
        };
        message.role = text(&fields, "role").unwrap_or_default();
        match message.role.as_str() {
            "system" => {
                if let Some(config) = scan::member(&fields, "output_config")
                    .filter(|config| scan::is_object(body, &config.value))
                {
                    message.effort = text(&scan::object(body, &config.value)?, "effort");
                }
            }
            "user" => {
                let Some(content) = scan::member(&fields, "content")
                    .filter(|content| scan::is_array(body, &content.value))
                else {
                    return Ok(message);
                };
                for block in scan::array(body, &content.value)? {
                    if !scan::is_object(body, &block) {
                        continue;
                    }
                    let block = scan::object(body, &block)?;
                    if text(&block, "type").as_deref() == Some("tool_result") {
                        message.results.extend(text(&block, "tool_use_id"));
                    }
                }
            }
            _ => {}
        }
        Ok(message)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::Value;

    const PROMPT: &str = r#"{"role":"user","content":"go"}"#;

    fn call(id: &str) -> String {
        format!(
            r#"{{"role":"assistant","content":[{{"type":"tool_use","id":"{id}","name":"t","input":{{}}}}]}}"#
        )
    }

    fn result(id: &str) -> String {
        format!(
            r#"{{"role":"user","content":[{{"type":"tool_result","tool_use_id":"{id}","content" : "\u0031"}}]}}"#
        )
    }

    fn says(effort: &str) -> String {
        format!(r#"{{"role":"system","content":[],"output_config":{{"effort":"{effort}"}}}}"#)
    }

    fn body(messages: &[String]) -> String {
        format!(
            r#"{{"model":"m","messages":[{}],"output_config":{{"effort":"high"}}}}"#,
            messages.join(",")
        )
    }

    fn stated(after: &str, effort: &str) -> Stated {
        Stated {
            after: after.to_owned(),
            effort: effort.to_owned(),
        }
    }

    fn told(
        messages: &[String],
        added: &[Stated],
        effort: Option<&str>,
    ) -> (String, Option<Change>) {
        let (out, change) = state(body(messages).as_bytes(), added, effort).unwrap();
        (String::from_utf8(out).unwrap(), change)
    }

    #[test]
    fn a_changed_effort_is_stated_behind_the_newest_result_and_stays_there() {
        let first = [PROMPT.to_owned(), says("high"), call("a"), result("a")];
        assert_eq!(told(&first, &[], Some("high")), (body(&first), None));
        let (out, change) = told(&first, &[], Some("low"));
        let mut want = first.to_vec();
        want.push(says("low"));
        assert_eq!(out, body(&want));
        assert_eq!(change, Some(Change::Add(stated("a", "low"))));
        // Claude Code sends the same request again, then the next one.
        let kept = [stated("a", "low")];
        assert_eq!(told(&first, &kept, Some("low")), (body(&want), None));
        let mut second = first.to_vec();
        second.extend([call("b"), result("b")]);
        want.extend([call("b"), result("b")]);
        assert_eq!(told(&second, &kept, Some("low")), (body(&want), None));
        // Back to the first effort: stated again, although Claude Code never said otherwise.
        want.push(says("high"));
        assert_eq!(
            told(&second, &kept, Some("high")),
            (body(&want), Some(Change::Add(stated("b", "high"))))
        );
    }

    #[test]
    fn a_request_sent_again_on_the_earlier_effort_takes_the_statement_back() {
        let first = [PROMPT.to_owned(), says("high"), call("a"), result("a")];
        assert_eq!(
            told(&first, &[stated("a", "low")], Some("high")),
            (body(&first), Some(Change::Remove("a".into())))
        );
        // Between two other efforts it is replaced.
        let (_, change) = told(&first, &[stated("a", "low")], Some("max"));
        assert_eq!(change, Some(Change::Add(stated("a", "max"))));
    }

    #[test]
    fn a_turn_back_at_the_effort_of_claude_codes_last_word_is_told_so() {
        let kept = [stated("a", "low")];
        let mut messages = vec![PROMPT.to_owned(), says("high"), call("a"), result("a")];
        let answer = r#"{"role":"assistant","content":[{"type":"text","text":"done"}]}"#;
        messages.extend([answer.to_owned(), PROMPT.to_owned()]);
        let (out, change) = told(&messages, &kept, Some("high"));
        let mut want = messages.clone();
        want.insert(4, says("low"));
        want.push(says("high"));
        assert_eq!(out, body(&want));
        let Some(Change::Add(second)) = change else {
            panic!("{change:?}");
        };
        // The next request writes the prompt as a list of blocks, and asks for the same.
        messages.pop();
        messages.push(r#"{"role":"user","content":[{"type":"text","text":"go"}]}"#.to_owned());
        messages.extend([call("b"), result("b")]);
        want = messages.clone();
        want.insert(4, says("low"));
        want.insert(7, says("high"));
        let kept = [kept[0].clone(), second];
        assert_eq!(told(&messages, &kept, Some("high")), (body(&want), None));
    }

    #[test]
    fn a_note_behind_the_result_carries_the_statement() {
        let note = r#"{"role":"system","content":[{"type":"text","text":"note"}]}"#;
        let messages = [
            PROMPT.to_owned(),
            says("high"),
            call("a"),
            result("a"),
            note.to_owned(),
        ];
        let (out, _) = told(&messages, &[], Some("low"));
        let out: Value = serde_json::from_str(&out).unwrap();
        assert_eq!(out["messages"].as_array().unwrap().len(), 5);
        assert_eq!(out["messages"][4]["output_config"]["effort"], "low");
        assert_eq!(out["messages"][4]["content"][0]["text"], "note");
    }

    #[test]
    fn nothing_is_stated_where_the_request_states_no_effort_or_a_message_cannot_stand() {
        let plain = [PROMPT.to_owned(), call("a"), result("a")];
        assert_eq!(told(&plain, &[], Some("low")), (body(&plain), None));
        assert_eq!(told(&plain, &[], None), (body(&plain), None));
        // A compaction view can put a prompt right behind a result.
        let followed = [
            PROMPT.to_owned(),
            says("high"),
            call("a"),
            result("a"),
            PROMPT.to_owned(),
        ];
        assert_eq!(
            told(&followed, &[stated("a", "low")], Some("high")),
            (body(&followed), None)
        );
        // Claude Code's own statement behind a result wins.
        let own = [
            PROMPT.to_owned(),
            says("high"),
            call("a"),
            result("a"),
            says("max"),
            call("b"),
            result("b"),
        ];
        assert_eq!(
            told(&own, &[stated("a", "low")], Some("max")),
            (body(&own), None)
        );
    }
}
