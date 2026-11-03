//! What the runner needs to know about stored OpenCode 1 messages: which are message
//! rows the contract counts, which are compaction markers, the per-message facts kept
//! at intake (runs, usage, the model named, size), and a provider's "prompt too long"
//! error.
use crate::bridge::shim::Field;
use serde_json::Value;

/// A message OpenCode will not change in a way the model sees: a user message, or an
/// assistant message whose step has finished.
pub fn finished(message: &Value) -> bool {
    message["info"]["role"] == "user"
        || (message["info"]["role"] == "assistant"
            && message["info"]["time"]["completed"].is_number())
}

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

/// The field of a part a tag or text edit changes: a tool's result (the shim edits its
/// output, or its error text for a failed call), else `text`.
fn field(part: &Value) -> Field {
    if part["type"] == "tool" {
        Field::Output
    } else {
        Field::Text
    }
}

/// How the session's runs stand after each stored entry, folded entry by entry. It
/// follows OpenCode 1.18.35's session loop (`session/prompt.ts`): a prompt sent while a
/// run is busy is stored at once and joins that run, whose loop re-reads the messages
/// before every step (`effect/runner.ts:115-122`, `session/prompt.ts:1088-1096`); the
/// loop exits only after an assistant message that finished without asking for tools
/// (`session/prompt.ts:1103-1130`) or that ended in an error, an abort included
/// (`session/processor.ts:694`, `session/prompt.ts:1319`). The next prompt then starts
/// a new run.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct RunFold {
    /// A run is under way after this entry, so a user message next joins it.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub open: bool,
    /// This entry is a user message that starts a new run.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub starts: bool,
    /// The newest assistant entry, by ordinal, when only user messages follow it and
    /// OpenCode sends it with a tool call, so the next request carries that call and its
    /// result forward.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pair: Option<u64>,
}

impl RunFold {
    /// The state after the entry at `ordinal`: a host user message when `prompt`, an
    /// assistant message when `assistant` is set, else a delivered send.
    pub fn next(self, ordinal: u64, prompt: bool, assistant: Option<AssistantFacts>) -> RunFold {
        if prompt {
            return RunFold {
                open: true,
                starts: !self.open,
                pair: self.pair,
            };
        }
        match assistant {
            Some(assistant) => RunFold {
                open: !assistant.ends_run,
                starts: false,
                pair: assistant.sends_tool_call.then_some(ordinal),
            },
            // A send delivered with a tool result rides inside the running run.
            None => RunFold {
                starts: false,
                ..self
            },
        }
    }
}

/// A user message the host stored: any user message except a send the runner
/// delivered with a tool result. Whether it starts a run depends on the run before it
/// ([`RunFold`]).
fn prompt(message: &Value) -> bool {
    message["info"]["role"] == "user" && !delivered_send(message)
}

/// What an assistant message means for its run.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct AssistantFacts {
    /// OpenCode's loop exits after this message: it ended in an error, or finished
    /// without asking for tools.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub ends_run: bool,
    /// OpenCode sends the message with at least one tool call whose result the request
    /// supplies.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub sends_tool_call: bool,
}

fn assistant_facts(message: &Value) -> Option<AssistantFacts> {
    let info = &message["info"];
    (info["role"] == "assistant").then_some(())?;
    let parts = message["parts"]
        .as_array()
        .map(Vec::as_slice)
        .unwrap_or_default();
    // Tool calls the provider ran itself carry their result inside the message.
    let client_calls = || {
        parts
            .iter()
            .filter(|part| part["type"] == "tool" && part["metadata"]["providerExecuted"] != true)
    };
    let errored = !info["error"].is_null();
    // OpenCode 1.18.35 `toModelMessages` (`session/message-v2.ts:258-266`) leaves out an
    // assistant message with an error, unless the error is an abort and the message
    // holds more than step markers and reasoning; every tool call of a message it sends
    // goes with a result, an interrupted one with an error result
    // (`session/message-v2.ts:338-373`).
    let sent = !errored
        || (info["error"]["name"] == "MessageAbortedError"
            && parts
                .iter()
                .any(|part| part["type"] != "step-start" && part["type"] != "reasoning"));
    // The loop keeps going while the newest assistant message holds a tool call, even
    // after a provider reported `stop`, except one that abort cleanup marked
    // interrupted (`session/prompt.ts:96-99`, `1103-1109`).
    let asks_tools = client_calls().any(|part| {
        !(part["state"]["status"] == "error" && part["state"]["metadata"]["interrupted"] == true)
    });
    let finished = info["finish"]
        .as_str()
        .is_some_and(|finish| !matches!(finish, "tool-calls" | "unknown"));
    Some(AssistantFacts {
        ends_run: errored || (finished && !asks_tools),
        sends_tool_call: sent && client_calls().next().is_some(),
    })
}

/// An assistant message that ended without an error and without asking for tools: as
/// the newest entry, it completes the turn it belongs to.
fn settles_turn(message: &Value) -> bool {
    message["info"]["error"].is_null()
        && assistant_facts(message).is_some_and(|assistant| assistant.ends_run)
}

/// What the compaction service needs to know about one message, computed once when
/// the message is stored so a model step never parses it again for these answers.
/// Each field is the single-message case of the slice function named on it.
#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct MessageFacts {
    /// The message's size in characters, as sent to the model.
    #[serde(default)]
    pub chars: u64,
    /// `(provider, provider/model)` of a user message that names its model
    /// ([`model_of`]).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<(String, String)>,
    /// A user message with a `model` object: what [`marker_pair`] attributes a
    /// native marker to.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub marker_user: bool,
    /// The message records a working path ([`marker_pair`]).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub path: bool,
    /// The whole request this assistant message measured ([`measured_input`]).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reading: Option<u64>,
    /// Its four usage counts when all four are present and not all zero ([`last_usage`]).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub usage: Option<(u64, u64, u64, u64)>,
    /// A provider's context-overflow refusal ([`overflow`]).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub overflow: Option<Overflow>,
    /// A user message the host stored ([`transcript`]); whether it starts a run is
    /// `run.starts`.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub prompt: bool,
    /// For an assistant message, what it means for its run ([`transcript`]).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub assistant: Option<AssistantFacts>,
    /// As the newest entry, the message completes its own turn ([`transcript`]).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub settled: bool,
    /// How the runs stand after this message, given the entries before it. Unlike the
    /// other fields this depends on the lineage, so [`message_facts`] leaves it at its
    /// default and the fold that stores the row fills it in with [`RunFold::next`].
    #[serde(default)]
    pub run: RunFold,
}

/// The [`MessageFacts`] of one message.
pub fn message_facts(message: &Value) -> MessageFacts {
    let one = [(0, message.clone())];
    let reading = request_tokens(message);
    MessageFacts {
        chars: message_chars(message) as u64,
        model: model_of(&one),
        marker_user: message["info"]["role"] == "user" && message["info"]["model"].is_object(),
        path: message["info"]["path"].is_object(),
        reading,
        usage: last_usage(&one),
        overflow: overflow(message),
        prompt: prompt(message),
        assistant: assistant_facts(message),
        settled: settles_turn(message),
        run: RunFold::default(),
    }
}

/// The `provider/model` name of the step: the newest user message's model.
pub fn model_of(entries: &[(u64, Value)]) -> Option<(String, String)> {
    entries.iter().rev().find_map(|(_, message)| {
        let info = &message["info"];
        (info["role"] == "user").then_some(())?;
        let provider = info["model"]["providerID"].as_str()?;
        let model = info["model"]["modelID"].as_str()?;
        Some((provider.to_owned(), format!("{provider}/{model}")))
    })
}

/// The whole request one assistant message measured, in tokens: OpenCode 1.18.35
/// stores `tokens.input` as the provider's input minus cache reads and cache writes
/// (`packages/opencode/src/session/session.ts:361-377`: AI SDK v6's `inputTokens`
/// includes cached tokens for every provider), so the request is
/// `input + cache.read + cache.write`. OpenCode records absent usage as 0, and aborted
/// or failed steps carry all-zero tokens, so a total of 0 is no reading: `None`.
fn request_tokens(message: &Value) -> Option<u64> {
    let info = &message["info"];
    (info["role"] == "assistant").then_some(())?;
    let tokens = &info["tokens"];
    let total = tokens["input"]
        .as_u64()?
        .checked_add(tokens["cache"]["read"].as_u64()?)?
        .checked_add(tokens["cache"]["write"].as_u64()?)?;
    (total > 0).then_some(total)
}

/// The newest finished assistant's stored usage, as `(input, cache_read,
/// cache_write, output)`. `None` unless that response records all four counts and at
/// least one is non-zero; an incomplete or empty response never borrows an older reading.
pub fn last_usage(entries: &[(u64, Value)]) -> Option<(u64, u64, u64, u64)> {
    let (_, message) = entries
        .iter()
        .rev()
        .find(|(_, message)| message["info"]["role"] == "assistant")?;
    let tokens = &message["info"]["tokens"];
    let input = tokens["input"].as_u64()?;
    let read = tokens["cache"]["read"].as_u64()?;
    let write = tokens["cache"]["write"].as_u64()?;
    let output = tokens["output"].as_u64()?;
    (input != 0 || read != 0 || write != 0 || output != 0).then_some((input, read, write, output))
}

/// The newest real reading of a whole request at or after ordinal `from`, as
/// `(ordinal, tokens)`. Rows without a reading are skipped, so an aborted step's
/// all-zero row never hides an earlier real one.
pub fn measured_input(entries: &[(u64, Value)], from: u64) -> Option<(u64, u64)> {
    entries
        .iter()
        .rev()
        .take_while(|(ordinal, _)| *ordinal >= from)
        .find_map(|(ordinal, message)| Some((*ordinal, request_tokens(message)?)))
}

/// What a context-overflow error stated. `limit` is set only when the provider's own
/// text names the window it enforced; it is never taken from a model catalog.
#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Overflow {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit: Option<u64>,
}

/// OpenCode 1.18.35 records a provider's "prompt too long" refusal as an assistant
/// message whose `error.name` is `ContextOverflowError`, with the provider's text in
/// `error.data.message` and its raw body in `error.data.responseBody`.
pub fn overflow(message: &Value) -> Option<Overflow> {
    let error = &message["info"]["error"];
    if message["info"]["role"] != "assistant" || error["name"] != "ContextOverflowError" {
        return None;
    }
    let texts = [
        error["data"]["message"].as_str().unwrap_or_default(),
        error["data"]["responseBody"].as_str().unwrap_or_default(),
    ];
    Some(Overflow {
        limit: texts.iter().find_map(|text| stated_limit(text)),
    })
}

/// The limit a provider's overflow text states, in the phrasings providers use:
/// Anthropic's `N tokens > M maximum`, OpenAI's `maximum context length is M tokens`,
/// and `exceeds the context window of M tokens`.
fn stated_limit(text: &str) -> Option<u64> {
    let number_before = |rest: &str| -> Option<u64> {
        let digits: String = rest
            .trim_start()
            .chars()
            .take_while(|c| c.is_ascii_digit() || *c == ',')
            .filter(char::is_ascii_digit)
            .collect();
        digits.parse().ok()
    };
    if let Some(at) = text.find(" maximum") {
        // `... 210000 tokens > 200000 maximum`
        let head = &text[..at];
        let start = head
            .rfind(|c: char| !(c.is_ascii_digit() || c == ','))
            .map_or(0, |i| i + 1);
        if head[..start].trim_end().ends_with('>') {
            return number_before(&head[start..]);
        }
    }
    for marker in [
        "maximum context length is",
        "context window of",
        "context length of",
    ] {
        if let Some(at) = text.find(marker) {
            if let Some(limit) = number_before(&text[at + marker.len()..]) {
                return Some(limit);
            }
        }
    }
    None
}

/// A rough token count of what the model reads for one part: its text, a tool's
/// input and output, or a reasoning block. Host bookkeeping such as ids and
/// timestamps never reaches the model, so it is not counted.
/// The characters the estimator counts for one part. Pi's blocks are counted here too
/// (a plain-string content, `thinking`, `toolCall` and `image`), so one estimator
/// serves both hosts' plans.
pub(crate) fn part_chars(part: &Value) -> usize {
    if let Some(text) = part.as_str() {
        return text.len();
    }
    match part["type"].as_str() {
        Some("text" | "reasoning") => part["text"].as_str().map_or(0, str::len),
        Some("tool") => {
            part["state"]["input"].to_string().len()
                + part["state"]["output"].as_str().map_or(0, str::len)
        }
        Some("file") => part["url"].as_str().map_or(0, str::len),
        Some("thinking") => part["thinking"].as_str().map_or(0, str::len),
        Some("toolCall") => part["arguments"].to_string().len(),
        Some("image") => part["data"].as_str().map_or(0, str::len),
        _ => 0,
    }
}

fn message_chars(message: &Value) -> usize {
    match message["parts"].as_array() {
        Some(parts) => parts.iter().map(part_chars).sum(),
        // A Pi row names its parts through the contract's projection.
        None => super::pi::chars(message) as usize,
    }
}

/// For each part of a message, in order: whether a text edit changes its tool output
/// (rather than its text), and its size in characters.
pub type PartShapes = Vec<(bool, u64)>;

/// The [`PartShapes`] of `message`.
pub fn part_shapes(message: &Value) -> PartShapes {
    message["parts"]
        .as_array()
        .map(Vec::as_slice)
        .unwrap_or_default()
        .iter()
        .map(|part| (field(part) == Field::Output, part_chars(part) as u64))
        .collect()
}

/// Store messages in OpenCode 1.x's own tables the way its projector does: each
/// message row's `data` is the message without `id` and `sessionID`, and each part
/// row's `data` the part without `id`, `messageID` and `sessionID`. One transaction,
/// so OpenCode never reads the compaction message without its summary.
pub fn store_messages(database: &std::path::Path, messages: &[Value]) -> Result<(), crate::Error> {
    let mut conn = rusqlite::Connection::open(database)?;
    conn.busy_timeout(std::time::Duration::from_millis(1500))?;
    let tx = conn.transaction()?;
    for message in messages {
        let info = &message["info"];
        let mut data = info.clone();
        let object = data.as_object_mut().ok_or("marker_message")?;
        let id = object.remove("id").ok_or("marker_message")?;
        let session = object.remove("sessionID").ok_or("marker_message")?;
        let created = info["time"]["created"].as_u64().ok_or("marker_message")?;
        tx.execute(
            "INSERT OR IGNORE INTO message (id, session_id, time_created, time_updated, data) VALUES (?1,?2,?3,?3,?4)",
            rusqlite::params![id.as_str(), session.as_str(), created as i64, data.to_string()],
        )?;
        for part in message["parts"].as_array().ok_or("marker_message")? {
            let mut data = part.clone();
            let object = data.as_object_mut().ok_or("marker_part")?;
            let part_id = object.remove("id").ok_or("marker_part")?;
            object.remove("messageID");
            object.remove("sessionID");
            tx.execute(
                "INSERT OR IGNORE INTO part (id, message_id, session_id, time_created, time_updated, data) VALUES (?1,?2,?3,?4,?4,?5)",
                rusqlite::params![part_id.as_str(), id.as_str(), session.as_str(), created as i64, data.to_string()],
            )?;
        }
    }
    tx.commit()?;
    // Retries keep the same native IDs. An existing row is accepted only after
    // reading back exactly the marker and summary that the hook will adopt.
    for message in messages {
        let mut expected = message["info"].clone();
        let info = expected.as_object_mut().ok_or("marker_message")?;
        let id = info.remove("id").ok_or("marker_message")?;
        let session = info.remove("sessionID").ok_or("marker_message")?;
        let (stored_session, raw): (String, String) = conn.query_row(
            "SELECT session_id,data FROM message WHERE id=?1",
            [id.as_str()],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )?;
        if stored_session != session.as_str().ok_or("marker_message")?
            || serde_json::from_str::<Value>(&raw)? != expected
        {
            return Err("marker_readback_mismatch".into());
        }
        let parts = message["parts"].as_array().ok_or("marker_message")?;
        let count: usize = conn.query_row(
            "SELECT COUNT(*) FROM part WHERE message_id=?1",
            [id.as_str()],
            |row| row.get(0),
        )?;
        if count != parts.len() {
            return Err("marker_readback_mismatch".into());
        }
        for part in parts {
            let mut expected = part.clone();
            let data = expected.as_object_mut().ok_or("marker_part")?;
            let part_id = data.remove("id").ok_or("marker_part")?;
            data.remove("messageID");
            data.remove("sessionID");
            let raw: String = conn.query_row(
                "SELECT data FROM part WHERE id=?1 AND message_id=?2 AND session_id=?3",
                rusqlite::params![part_id.as_str(), id.as_str(), session.as_str()],
                |row| row.get(0),
            )?;
            if serde_json::from_str::<Value>(&raw)? != expected {
                return Err("marker_readback_mismatch".into());
            }
        }
    }
    Ok(())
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
