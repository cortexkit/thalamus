//! A person's text kept away from the agent's own commands, both ways.
//!
//! The agent looks for commands anywhere in a prompt. It acts on a `/plan`, `/learn` or
//! `/usage` that has white space or the text's start before it and white space or the text's
//! end after it: it adds instructions of its own to the request, changes the words, or answers
//! without asking the model. The runner then never finds the prompt it sent. No launch option
//! turns that off, and another release can bring other commands (measured on 1.5.29 and 1.6.1).
//!
//! So the host writes every `/word` with one [`MARK`] directly before it ([`to_agent`]), and
//! every reader of what the agent made of the text takes that one mark off again
//! ([`from_agent`]): the journal reader for the stored prompt, and the gateway for each model
//! request. A mark that was there before gets one more, so taking one off gives back the text
//! sent. Text without a mark reads as it is stored, as in every chat from before the marks.

use serde_json::Value;
use std::borrow::Cow;

pub(super) use crate::runner::store::entry_codec::pi_delivery::MARK;

/// Whether `c` before a `/` makes it part of a word or a path, where no command begins.
fn joins(c: char) -> bool {
    c.is_alphanumeric() || matches!(c, '_' | '-' | '.' | '~' | '/' | '\\')
}

/// Where each `/word` of `text` begins that the agent could take for a command, and whether
/// marks stand directly before it. Those marks don't count as the character before the word,
/// so a text has the same places with and without them.
fn words(text: &str) -> impl Iterator<Item = (usize, bool)> + '_ {
    let mut before = None;
    let mut marked = false;
    text.char_indices().filter_map(move |(at, c)| {
        if c == MARK {
            marked = true;
            return None;
        }
        let found = c == '/'
            && !before.is_some_and(joins)
            && text[at + 1..].starts_with(char::is_alphabetic);
        let place = found.then_some((at, marked));
        (before, marked) = (Some(c), false);
        place
    })
}

/// The text to give the agent for a person's prompt `text`.
pub(super) fn to_agent(text: &str) -> Cow<'_, str> {
    let mut out = String::new();
    let mut from = 0;
    for (at, _) in words(text) {
        out.push_str(&text[from..at]);
        out.push(MARK);
        from = at;
    }
    rest(text, out, from)
}

/// The text sent, from a prompt `text` as the agent holds it.
pub(super) fn from_agent(text: &str) -> Cow<'_, str> {
    let mut out = String::new();
    let mut from = 0;
    for (at, _) in words(text).filter(|(_, marked)| *marked) {
        out.push_str(&text[from..at - MARK.len_utf8()]);
        from = at;
    }
    rest(text, out, from)
}

fn rest(text: &str, mut out: String, from: usize) -> Cow<'_, str> {
    if from == 0 && out.is_empty() {
        return Cow::Borrowed(text);
    }
    out.push_str(&text[from..]);
    Cow::Owned(out)
}

/// Take the marks off every text of the user's side in the request `body`: the prompts, and
/// the agent's own requests that repeat them, such as the one for a title. Tool results and
/// the model's replies are never touched.
pub(super) fn restore_request(body: &mut Value) {
    let texts = body
        .get_mut("contents")
        .and_then(Value::as_array_mut)
        .into_iter()
        .flatten()
        .filter(|item| item["role"] != "model")
        .filter_map(|item| item.get_mut("parts")?.as_array_mut())
        .flatten()
        .filter_map(|part| part.get_mut("text"));
    for text in texts {
        let sent = match text.as_str().map(from_agent) {
            Some(Cow::Owned(sent)) => sent,
            _ => continue,
        };
        *text = Value::String(sent);
    }
}

/// Whether `text`, as a request carries it, holds the stored prompt `stored`. The agent stores
/// a prompt whole, but leaves characters that show nothing out of its requests: private-use
/// ones such as [`MARK`], control codes, zero-width spaces and soft hyphens (measured on
/// 1.5.29 and 1.6.1). A difference in such characters alone is none.
pub(super) fn holds(text: &str, stored: &str) -> bool {
    let shown = |text: &str| -> String {
        text.chars()
            .filter(|c| c.is_alphanumeric() || c.is_whitespace() || c.is_ascii_graphic())
            .collect()
    };
    text.contains(stored) || shown(text).contains(&shown(stored))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    const TEXTS: [(&str, &str); 24] = [
        ("/usage", "\u{E000}/usage"),
        ("/plan x", "\u{E000}/plan x"),
        (" /usage", " \u{E000}/usage"),
        (
            "open /learn page\n/plan\t/x",
            "open \u{E000}/learn page\n\u{E000}/plan\t\u{E000}/x",
        ),
        ("a\u{3000}/plan", "a\u{3000}\u{E000}/plan"),
        (
            "(/plan) `/learn` \"/x\"",
            "(\u{E000}/plan) `\u{E000}/learn` \"\u{E000}/x\"",
        ),
        (
            "see /Users/x and /etc/hosts",
            "see \u{E000}/Users/x and \u{E000}/etc/hosts",
        ),
        ("/über", "\u{E000}/über"),
        (
            "a/b ./c ../d ~/e http://f \\/g",
            "a/b ./c ../d ~/e http://f \\/g",
        ),
        ("1/2 é/b 日/b", "1/2 é/b 日/b"),
        ("/ /1 // /", "/ /1 // /"),
        ("", ""),
        ("plain", "plain"),
        ("ends with /", "ends with /"),
        // A person's own marks.
        ("\u{E000}", "\u{E000}"),
        ("own \u{E000} here", "own \u{E000} here"),
        ("\u{E000}/usage", "\u{E000}\u{E000}/usage"),
        ("\u{E000}\u{E000}/plan x", "\u{E000}\u{E000}\u{E000}/plan x"),
        ("a\u{E000}/b", "a\u{E000}/b"),
        ("a \u{E000}/b", "a \u{E000}\u{E000}/b"),
        ("/\u{E000}/plan", "/\u{E000}/plan"),
        ("\u{E000} /plan", "\u{E000} \u{E000}/plan"),
        ("/plan\u{E000}", "\u{E000}/plan\u{E000}"),
        ("👩\u{200D}💻 /plan", "👩\u{200D}💻 \u{E000}/plan"),
    ];

    #[test]
    fn every_text_comes_back_as_sent_and_each_word_after_a_slash_is_marked() {
        for (sent, given) in TEXTS {
            assert_eq!(to_agent(sent), given, "{sent:?}");
            assert_eq!(from_agent(given), sent, "{sent:?}");
        }
    }

    /// The agent's requests wrap a prompt or repeat it bare. A chat from before the marks has
    /// none, and its requests go out as they came.
    #[test]
    fn a_request_loses_the_marks_of_its_prompts_and_nothing_else() {
        for (sent, given) in TEXTS {
            let request = |text: &str| {
                json!({"systemInstruction": {"parts": [{"text": "\u{E000}/plan"}]}, "contents": [
                    {"role": "user", "parts": [
                        {"text": format!("<USER_REQUEST>\n{text}\n</USER_REQUEST>\n<ADDITIONAL_METADATA>")},
                        {"inlineData": {"mimeType": "image/png", "data": "AA=="}}]},
                    {"role": "model", "parts": [{"text": "\u{E000}/plan"}]},
                    {"role": "user", "parts": [{"functionResponse": {"name": "echo",
                        "response": {"output": "\u{E000}/plan"}}}]},
                    {"role": "user", "parts": [{"text": text}]}]})
            };
            let mut body = request(given);
            restore_request(&mut body);
            assert_eq!(body.to_string(), request(sent).to_string(), "{sent:?}");
        }
    }

    #[test]
    fn a_prompt_is_found_without_the_characters_the_agent_drops() {
        for stored in [
            "a\u{E000}b",
            "a\u{200B}b",
            "a\u{AD}b",
            "\u{FEFF}ab",
            "a\u{1B}b",
            "a\u{F000}b",
        ] {
            assert!(
                holds("<USER_REQUEST>\nab\n</USER_REQUEST>", stored),
                "{stored:?}"
            );
        }
        assert!(holds("<USER_REQUEST>\nüb 日\n</USER_REQUEST>", "üb 日"));
        for other in ["ac", "a b", "aéb", "a.b"] {
            assert!(
                !holds("<USER_REQUEST>\nab\n</USER_REQUEST>", other),
                "{other:?}"
            );
        }
    }
}
