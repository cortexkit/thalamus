//! What the runner needs to know about stored OpenCode 1 messages: which are message
//! rows the contract counts, which are compaction markers, and which are sends the
//! runner delivered with a tool result. No live host stores this form any more; the
//! descriptor fallback (`runner::media::describe`) still decodes with the OpenCode 1
//! codec, and shared readers still test rows for it, which other hosts' rows never match.
use serde_json::Value;

/// Which of a session's stored OpenCode 1 messages, in host order, are entries the
/// runner counts and serves (W4.2 in `cortexkit-role-compaction`'s contract): every
/// message except the two rows of a compaction pair whose summary completed, that is the
/// assistant summary (`summary`, a `finish`, no `error`) and the user message carrying
/// the `compaction` part it answers. Until its summary completes, the opener is an entry:
/// OpenCode sends it to the model. A step that died before its model call counts.
pub fn counted_rows(messages: &[Value]) -> Vec<bool> {
    let completed_summary = |info: &Value| {
        info["role"] == "assistant"
            && info["summary"] == true
            && truthy(&info["finish"])
            && !truthy(&info["error"])
    };
    let completed: std::collections::HashSet<&str> = messages
        .iter()
        .filter(|message| completed_summary(&message["info"]))
        .filter_map(|message| message["info"]["parentID"].as_str())
        .collect();
    messages
        .iter()
        .map(|message| {
            let info = &message["info"];
            let opener = info["role"] == "user"
                && info["id"].as_str().is_some_and(|id| completed.contains(id))
                && message["parts"]
                    .as_array()
                    .is_some_and(|parts| parts.iter().any(|part| part["type"] == "compaction"));
            !(completed_summary(info) || opener)
        })
        .collect()
}

/// JavaScript truthiness of a stored value, as OpenCode tests these fields.
fn truthy(value: &Value) -> bool {
    match value {
        Value::Null => false,
        Value::Bool(b) => *b,
        Value::String(s) => !s.is_empty(),
        Value::Number(n) => n.as_f64().is_some_and(|n| n != 0.0),
        _ => true,
    }
}

/// A message whose every part is a `compaction` part: the marker a native cut writes.
pub fn compaction_only(message: &Value) -> bool {
    message["parts"].as_array().is_some_and(|parts| {
        !parts.is_empty() && parts.iter().all(|part| part["type"] == "compaction")
    })
}

/// OpenCode's native compaction records: the user message carrying a `compaction`
/// part and the assistant summary answering it. The runner writes them as host
/// bookkeeping; they are never transcript entries, read entries or tagged parts.
pub fn marker(message: &Value) -> bool {
    message["info"]["summary"] == true
        || message["parts"]
            .as_array()
            .is_some_and(|parts| parts.iter().any(|part| part["type"] == "compaction"))
}

/// The `info` member that marks a transcript entry the runner wrote itself: a send
/// delivered with a tool result. OpenCode never stores such an entry; its text reached
/// the model appended to that tool result's output, so the host's message array has no
/// message with its id.
pub const DELIVERED_SEND: &str = "thalamus_delivery";

/// Whether `message` is a runner-written entry for a send delivered with a tool
/// result (see [`DELIVERED_SEND`]) rather than a host message.
pub fn delivered_send(message: &Value) -> bool {
    message["info"][DELIVERED_SEND].is_object()
}

#[cfg(test)]
mod counting_tests {
    use super::counted_rows;
    use serde_json::json;

    /// A compaction pair stops being two entries only when its summary completes; until
    /// then OpenCode sends the opener to the model, so it counts. A dead step counts too.
    #[test]
    fn only_a_completed_pair_is_left_out() {
        let user =
            |id: &str, kind: &str| json!({"info":{"id":id,"role":"user"},"parts":[{"type":kind}]});
        let summary = |parent: &str, finish: Option<&str>| {
            json!({"info":{"id":format!("s-{parent}"),"role":"assistant","summary":true,
                "parentID":parent,"finish":finish},"parts":[{"type":"text","text":"so far"}]})
        };
        let dead = json!({"info":{"id":"dead","role":"assistant"},"parts":[]});
        let rows = [
            user("u1", "text"),
            user("done", "compaction"),
            summary("done", Some("stop")),
            user("open", "compaction"),
            summary("open", None),
            dead,
        ];
        assert_eq!(
            counted_rows(&rows),
            [true, false, false, true, true, true],
            "a completed pair is left out; an unfinished pair's opener and summary count"
        );
    }
}
