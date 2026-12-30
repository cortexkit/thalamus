//! One reply of Google's, put together from its stream's events in the form the agent sends
//! it back in: the model's thinking as one part when Google signed the words after it, the
//! words as one part with that signature, then its calls. For a chat with a compaction provider the gateway takes the thinking out
//! of the agent's request again, and so does [`repeated`].
//!
//! The form matters for the prompt cache: a fork's request that carries the chat's answer
//! is then a prefix of the chat's own next request.
use super::super::{history::omit_thinking, payer::finish_word};
use crate::neutral::antigravity::reader_tool_name;
use crate::runner::fork::ReplyFinish;
use serde_json::{json, Map, Value};

/// The token counts a reply reported, as Google counts them: the prompt with what came
/// from the cache, and the thinking apart from the answer. `None` is a count that never
/// came, not 0.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct ReplyUsage {
    prompt: Option<u64>,
    pub cached: Option<u64>,
    pub output: Option<u64>,
    pub thinking: Option<u64>,
}

impl ReplyUsage {
    /// The events carry running totals, and a later one can omit a count an earlier one had.
    fn update(&mut self, usage: &Value) {
        for (slot, name) in [
            (&mut self.prompt, "promptTokenCount"),
            (&mut self.cached, "cachedContentTokenCount"),
            (&mut self.output, "candidatesTokenCount"),
            (&mut self.thinking, "thoughtsTokenCount"),
        ] {
            if let Some(count) = usage[name].as_u64() {
                *slot = Some(count);
            }
        }
    }

    /// The prompt tokens that didn't come from the cache.
    pub fn uncached(&self) -> Option<u64> {
        self.prompt?.checked_sub(self.cached.unwrap_or(0))
    }

    pub fn reported(&self) -> bool {
        *self != Self::default()
    }
}

/// A call the reply makes, under the name and arguments the plan's tool takes.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Call {
    /// The model's own id for the call, or one made from its place when it gave none.
    pub id: String,
    /// The name in the request's tool list, which the call's result repeats.
    pub declared: String,
    pub name: String,
    pub arguments: Value,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub(crate) struct Reply {
    thinking: String,
    text: String,
    signature: Option<String>,
    /// The call parts as the agent repeats them.
    calls: Vec<Value>,
    called: Vec<Call>,
    /// How much of `text` had come when the first call did.
    before_call: Option<usize>,
    /// Google's reason for the end of the answer. Only a whole answer has one.
    finish_reason: Option<String>,
    pub response_id: Option<String>,
    pub usage: ReplyUsage,
}

impl Reply {
    /// Take in one event of the stream.
    pub fn event(&mut self, event: &Value) {
        if let Some(id) = event["responseId"].as_str() {
            self.response_id = Some(id.to_owned());
        }
        self.usage.update(&event["usageMetadata"]);
        let candidate = &event["candidates"][0];
        for part in candidate["content"]["parts"]
            .as_array()
            .into_iter()
            .flatten()
        {
            self.part(part);
        }
        if let Some(reason) = candidate["finishReason"].as_str() {
            self.finish_reason = Some(reason.to_owned());
        }
    }

    fn part(&mut self, part: &Value) {
        if part["thought"] == true {
            return self
                .thinking
                .push_str(part["text"].as_str().unwrap_or_default());
        }
        if part["functionCall"].is_object() {
            return self.call(part);
        }
        if let Some(text) = part["text"].as_str() {
            self.text.push_str(text);
        }
        if let Some(signature) = part["thoughtSignature"].as_str() {
            self.signature = Some(signature.to_owned());
        }
    }

    fn call(&mut self, part: &Value) {
        self.before_call.get_or_insert(self.text.len());
        let call = &part["functionCall"];
        let declared = call["name"].as_str().unwrap_or_default();
        let given = call
            .get("args")
            .filter(|args| args.is_object())
            .cloned()
            .unwrap_or_else(|| json!({}));
        let mut arguments = given.clone();
        // The agent asks for this one beside each tool's own arguments, and keeps it.
        if let Some(arguments) = arguments.as_object_mut() {
            arguments.remove("toolSummary");
        }
        self.called.push(Call {
            id: call["id"]
                .as_str()
                .filter(|id| !id.is_empty())
                .map_or_else(|| format!("call-{}", self.called.len()), str::to_owned),
            declared: declared.to_owned(),
            name: reader_tool_name(declared).to_owned(),
            arguments,
        });
        let mut repeated = Map::new();
        repeated.insert(
            "functionCall".into(),
            json!({"name": declared, "args": given}),
        );
        if let Some(signature) = part.get("thoughtSignature") {
            repeated.insert("thoughtSignature".into(), signature.clone());
        }
        self.calls.push(Value::Object(repeated));
    }

    /// Whether the reply ended its turn and the agent repeats it from then on: whole, or cut
    /// at Google's output limit after its first words. The agent throws away one cut before
    /// them (`stream::relay`).
    pub fn ends_turn(&self) -> bool {
        match self.finish() {
            ReplyFinish::EndTurn => true,
            ReplyFinish::MaxTokens => !self.text.trim().is_empty(),
            _ => false,
        }
    }

    pub fn complete(&self) -> bool {
        self.finish_reason.is_some()
    }

    pub fn finish(&self) -> ReplyFinish {
        if !self.complete() {
            return ReplyFinish::ModelError;
        }
        if !self.calls.is_empty() {
            return ReplyFinish::ToolCall;
        }
        match finish_word(self.finish_reason.as_deref(), false) {
            Some("stop") => ReplyFinish::EndTurn,
            Some("length") => ReplyFinish::MaxTokens,
            _ => ReplyFinish::ModelError,
        }
    }

    /// The reply's words before its first call, as a reader sees them: without the message
    /// numbers a model can repeat from a history that shows them.
    pub fn answer(&self) -> String {
        let words = &self.text[..self.before_call.unwrap_or(self.text.len())];
        crate::neutral::reply_text::Cleaning::CopiedNumbers.clean(words)
    }

    /// What arrived for accounting, including thinking not signed for reuse in a request.
    pub fn cut_content(&self) -> crate::runner::fork::tools::ReplyContent<'_> {
        let mut content = crate::runner::fork::tools::ReplyContent::default();
        content.push_text(&self.text, false);
        content.push_text(&self.thinking, true);
        for call in &self.calls {
            content.arguments(&call["functionCall"]["args"]);
        }
        content
    }

    /// The reply as an item of the request after it, thinking and calls included.
    pub fn item(&self) -> Option<Value> {
        let mut parts = self.words(&self.text);
        parts.extend(self.calls.iter().cloned());
        self.after_thinking(parts)
    }

    /// The reply as an item that needs no result: its words before its first call.
    pub fn finished_item(&self) -> Option<Value> {
        self.after_thinking(self.words(&self.text[..self.before_call.unwrap_or(self.text.len())]))
    }

    /// `None` for a reply that says nothing: thinking alone is no turn.
    fn after_thinking(&self, mut parts: Vec<Value>) -> Option<Value> {
        if parts.is_empty() {
            return None;
        }
        // The signature proves the thinking to Google. Without one the agent leaves it out.
        if !self.thinking.is_empty() && self.signature.is_some() {
            parts.insert(0, json!({"text": self.thinking, "thought": true}));
        }
        Some(json!({"role": "model", "parts": parts}))
    }

    fn words(&self, text: &str) -> Vec<Value> {
        if text.is_empty() {
            return Vec::new();
        }
        let mut part = json!({"text": text});
        if let Some(signature) = &self.signature {
            part["thoughtSignature"] = json!(signature);
        }
        vec![part]
    }

    /// The calls to run; `None` when one of them can't be told from another.
    pub fn calls(&self) -> Option<&[Call]> {
        let mut ids = std::collections::HashSet::new();
        self.called
            .iter()
            .all(|call| !call.declared.is_empty() && ids.insert(call.id.as_str()))
            .then_some(self.called.as_slice())
    }
}

/// `item` as it goes to Google for a chat that has a compaction provider, or has none.
pub(crate) fn repeated(mut item: Value, has_provider: bool) -> Value {
    if has_provider {
        omit_thinking(std::slice::from_mut(&mut item));
    }
    item
}

#[cfg(test)]
mod tests {
    use super::*;

    fn read(events: &[Value]) -> Reply {
        let mut reply = Reply::default();
        for event in events {
            reply.event(event);
        }
        reply
    }

    fn piece(part: Value) -> Value {
        json!({"candidates": [{"content": {"role": "model", "parts": [part]}}], "responseId": "r"})
    }

    fn end(part: Value, reason: &str) -> Value {
        let mut event = piece(part);
        event["candidates"][0]["finishReason"] = json!(reason);
        event["usageMetadata"] = json!({"promptTokenCount": 100, "cachedContentTokenCount": 90,
            "candidatesTokenCount": 7, "thoughtsTokenCount": 3});
        event
    }

    #[test]
    fn a_replys_pieces_become_one_thinking_part_and_one_text_with_its_signature() {
        let reply = read(&[
            piece(json!({"text": "Let me ", "thought": true})),
            piece(json!({"text": "think.", "thought": true})),
            piece(json!({"text": "Hel"})),
            piece(json!({"text": "lo."})),
            end(json!({"text": "", "thoughtSignature": "c2ln"}), "STOP"),
        ]);
        assert_eq!(reply.finish(), ReplyFinish::EndTurn);
        assert_eq!(reply.answer(), "Hello.");
        let thinking = json!({"text": "Let me think.", "thought": true});
        let words = json!({"text": "Hello.", "thoughtSignature": "c2ln"});
        let whole = json!({"role": "model", "parts": [thinking, words]});
        assert_eq!(reply.item(), Some(whole.clone()));
        assert_eq!(reply.finished_item(), Some(whole.clone()));
        assert_eq!(repeated(whole.clone(), false), whole);
        assert_eq!(
            repeated(whole, true),
            json!({"role": "model", "parts": [words]})
        );
        assert_eq!(reply.response_id.as_deref(), Some("r"));
        assert_eq!(reply.usage.uncached(), Some(10));
        assert_eq!(reply.usage.output, Some(7));
        assert_eq!(reply.usage.thinking, Some(3));
    }

    #[test]
    fn an_answer_is_the_text_before_the_first_call_and_the_calls_follow_all_words() {
        let reply = read(&[
            piece(json!({"text": "Looking. "})),
            piece(
                json!({"functionCall": {"id": "m1", "name": "mcp_thalamus_echo",
                "args": {"text": "a", "toolSummary": "Echo"}}, "thoughtSignature": "c2lnMQ=="}),
            ),
            piece(json!({"functionCall": {"name": "list_dir"}})),
            end(json!({"text": "And more."}), "STOP"),
        ]);
        assert_eq!(reply.finish(), ReplyFinish::ToolCall);
        assert_eq!(reply.answer(), "Looking.");
        assert_eq!(
            reply.item(),
            Some(json!({"role": "model", "parts": [
                {"text": "Looking. And more."},
                {"functionCall": {"name": "mcp_thalamus_echo",
                    "args": {"text": "a", "toolSummary": "Echo"}}, "thoughtSignature": "c2lnMQ=="},
                {"functionCall": {"name": "list_dir", "args": {}}},
            ]}))
        );
        let calls = reply.calls().unwrap();
        assert_eq!(calls[0].name, "echo");
        assert_eq!(calls[0].arguments, json!({"text": "a"}));
        assert_eq!(
            (calls[1].id.as_str(), calls[1].name.as_str()),
            ("call-1", "list_dir")
        );
    }

    #[test]
    fn thinking_goes_back_only_before_words_google_signed() {
        let reply = read(&[
            piece(json!({"text": "Hm.", "thought": true})),
            piece(json!({"text": "Look."})),
            end(
                json!({"functionCall": {"name": "x", "args": {}}, "thoughtSignature": "Y2FsbA=="}),
                "STOP",
            ),
        ]);
        let item = reply.item().unwrap();
        assert_eq!(item["parts"][0], json!({"text": "Look."}), "{item}");
    }

    #[test]
    fn thinking_without_words_is_no_turn() {
        let reply = read(&[end(json!({"text": "Hm.", "thought": true}), "STOP")]);
        assert_eq!(reply.item(), None);
        assert_eq!(reply.answer(), "");
    }

    #[test]
    fn a_number_the_model_wrote_before_its_answer_is_no_part_of_it() {
        let reply = read(&[
            piece(json!({"text": "§1"})),
            end(json!({"text": "2§ Yes."}), "STOP"),
        ]);
        assert_eq!(reply.answer(), "Yes.");
    }

    #[test]
    fn a_reply_that_stops_early_or_for_another_reason_is_no_answer() {
        assert_eq!(
            read(&[piece(json!({"text": "Hel"}))]).finish(),
            ReplyFinish::ModelError
        );
        for (reason, finish) in [
            ("MAX_TOKENS", ReplyFinish::MaxTokens),
            ("SAFETY", ReplyFinish::ModelError),
        ] {
            assert_eq!(
                read(&[end(json!({"text": "x"}), reason)]).finish(),
                finish,
                "{reason}"
            );
        }
    }
}
