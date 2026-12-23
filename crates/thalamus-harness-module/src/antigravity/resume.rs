//! The prompt that makes the agent go on with a turn a restart cut, and how it is kept from
//! everybody.
//!
//! Only a prompt starts the agent's turn, so the host sends one whose whole text is
//! [`prompt`] of an id the runner recorded for the session before. The agent stores it as a
//! prompt step, adds its own notice that its background work stopped, and repeats both in
//! every later request. Neither is part of the conversation: the journal reader leaves both
//! steps out ([`super::history::Journal`]), and the gateway takes both items out of every
//! request before it looks at it ([`strip`]). A person who types the same words has no
//! recorded id, so their message stays.

use serde_json::Value;
use std::collections::BTreeSet;

const PREFIX: &str = "thalamus-resume:";
/// How the agent wraps a prompt in its requests. The time and settings notes follow.
const WRAPPER: (&str, &str) = ("<USER_REQUEST>\n", "\n</USER_REQUEST>");

/// The text of the prompt for trigger `id`.
pub(super) fn prompt(id: &str) -> String {
    format!("{PREFIX}{id}")
}

/// The id a prompt names when its whole text is a trigger's.
pub(super) fn id(text: &str) -> Option<&str> {
    text.strip_prefix(PREFIX).filter(|id| !id.is_empty())
}

/// The id a request item names when it holds one wrapped prompt whose whole text is a
/// trigger's.
fn item_id(item: &Value) -> Option<&str> {
    let [part] = item["parts"].as_array()?.as_slice() else {
        return None;
    };
    let words = part["text"].as_str()?.strip_prefix(WRAPPER.0)?;
    let (words, _) = words.split_once(WRAPPER.1)?;
    (item["role"] == "user").then(|| id(words)).flatten()
}

fn items(body: &Value) -> &[Value] {
    body["contents"].as_array().map_or(&[], Vec::as_slice)
}

/// Whether `body` holds an item that reads like a trigger, so that [`strip`] needs the
/// session's recorded ids.
pub(super) fn mentions(body: &Value) -> bool {
    items(body).iter().any(|item| item_id(item).is_some())
}

/// Take every trigger in `recorded` out of `body`, each with the agent's notice if that is
/// the item right after it.
pub(super) fn strip(body: &mut Value, recorded: &BTreeSet<String>) {
    let mut after_trigger = false;
    let kept: Vec<bool> = items(body)
        .iter()
        .map(|item| {
            let trigger = item_id(item).is_some_and(|id| recorded.contains(id));
            let notice = after_trigger && super::gateway::history::is_resume_notice(item);
            after_trigger = trigger;
            !trigger && !notice
        })
        .collect();
    if let Some(contents) = body["contents"].as_array_mut() {
        let mut kept = kept.into_iter();
        contents.retain(|_| kept.next().unwrap_or(true));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::antigravity::gateway::history::NOTICE_PREFIX;
    use serde_json::json;

    fn wrapped(text: &str) -> Value {
        json!({"role":"user","parts":[{"text":format!(
            "<USER_REQUEST>\n{text}\n</USER_REQUEST>\n<ADDITIONAL_METADATA>\nThe current local time is: t.\n</ADDITIONAL_METADATA>"
        )}]})
    }

    fn notice() -> Value {
        json!({"role":"user","parts":[{"text":format!("{NOTICE_PREFIX}. More.")}]})
    }

    fn stripped(contents: &[Value]) -> Vec<Value> {
        let mut body = json!({"contents":contents,"tools":[1]});
        let recorded = ["msg_a".to_owned(), "msg_b".to_owned()].into();
        strip(&mut body, &recorded);
        assert_eq!(body["tools"], json!([1]));
        body["contents"].as_array().unwrap().clone()
    }

    #[test]
    fn a_recorded_trigger_leaves_the_request_with_the_notice_right_after_it() {
        let results = json!({"role":"user","parts":[{"functionResponse":{"name":"echo","response":{"output":"x"}}}]});
        let reply = json!({"role":"model","parts":[{"text":"done"}]});
        let cut = [wrapped("go"), results];
        for resumed in [
            vec![wrapped("thalamus-resume:msg_a"), notice()],
            vec![wrapped("thalamus-resume:msg_a")],
            vec![
                wrapped("thalamus-resume:msg_a"),
                notice(),
                wrapped("thalamus-resume:msg_b"),
                notice(),
            ],
        ] {
            let request = [cut.to_vec(), resumed.clone()].concat();
            assert!(mentions(&json!({"contents":request})));
            assert_eq!(stripped(&request), cut);
            // The same items stay in the history of every later request.
            let later = [request, vec![reply.clone(), wrapped("later")]].concat();
            assert_eq!(
                stripped(&later),
                [cut.to_vec(), vec![reply.clone(), wrapped("later")]].concat()
            );
        }
    }

    #[test]
    fn a_notice_after_anything_else_and_a_persons_own_words_stay() {
        for kept in [
            vec![wrapped("hello"), notice()],
            vec![wrapped("thalamus-resume:msg_unknown"), notice()],
            vec![wrapped("thalamus-resume:msg_a and more"), notice()],
            vec![wrapped("say thalamus-resume:msg_a"), notice()],
            vec![
                json!({"role":"model","parts":[{"text":"<USER_REQUEST>\nthalamus-resume:msg_a\n</USER_REQUEST>"}]}),
            ],
        ] {
            assert_eq!(stripped(&kept), kept);
        }
        let discarded = json!({"role":"user","parts":[{"text":"Error: A response attempt was discarded because it was too long"}]});
        let request = [wrapped("thalamus-resume:msg_a"), discarded.clone()];
        assert_eq!(stripped(&request), [discarded]);
        // Only the one item right after a trigger goes.
        assert_eq!(
            stripped(&[wrapped("thalamus-resume:msg_a"), notice(), notice()]),
            [notice()]
        );
    }
}
