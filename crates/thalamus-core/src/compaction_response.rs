//! The reply to a harness request to summarise its own conversation.
//!
//! The harness asks for a summary when its local history approaches the limit it enforces
//! on itself, then replaces that history with the answer. Left alone, the request would go
//! to the provider and the answer would be a real summary — but the conversation's history
//! is already managed here, and a second, independent summary would compete with it.
//!
//! So the request is answered locally with a short placeholder. The harness truncates its
//! own history and carries the placeholder forward, which is what lifts its local ceiling;
//! the durable history it will actually see continues to be assembled elsewhere and
//! arrives, as always, in the messages forwarded on later turns.
//!
//! The reply reproduces the provider's own streaming shape rather than a minimal valid
//! one, because the harness parses it with the same reader it uses for real replies.

use serde_json::json;
use sha2::{Digest, Sha256};

/// Opt-in for answering the summary request here instead of forwarding it.
///
/// A reply the harness cannot read leaves it unable to compact at all, so until that has
/// been watched end to end against a real harness the capability is unreachable rather
/// than merely undeployed: a build reaches production for reasons unrelated to this work,
/// so "not deployed yet" is a promise about process where this is a property of the code.
///
/// Delete this gate once the behaviour is proven, rather than defaulting it on, so
/// production has one path rather than two.
const ANSWER_LOCALLY_ENV: &str = "AIPROXY_ANSWER_COMPACTION";

/// Whether to answer a recognised summary request rather than forward it.
pub fn answer_locally_enabled() -> bool {
    std::env::var(ANSWER_LOCALLY_ENV).is_ok_and(|value| value == "1")
}

/// The text handed back as the summary.
///
/// It is short by design: the harness stores it as the entire prior conversation, so every
/// byte here is carried for the rest of the session. It says only what its reader needs to
/// know, since a longer placeholder would be re-read on every subsequent turn without
/// telling anyone anything more.
///
/// It is wrapped in the tags the request asks for. The harness looks for a reply carrying
/// them and otherwise falls back to the last text it received, so an untagged reply is
/// still accepted -- but only by that fallback, which also catches unrelated replies and is
/// the first thing a rewrite of that path would drop. Answering in the form the request
/// asked for keeps this on the path built for it. The tags are unwrapped before the text is
/// shown, so they cost nothing in the conversation that follows.
const PLACEHOLDER_SUMMARY: &str = "<summary>\nConversation history compacted and preserved \
     by Magic Context. Full context continues to be served automatically.\n</summary>";

/// Identifies one synthesized reply, in the shape the harness expects for a message id.
///
/// Two halves, neither of which requires anything to be written down: the conversation it
/// belongs to, and which request within that conversation it answered. The first half can
/// be checked by anything that knows the conversation; the second only distinguishes one
/// request from another, since a length and a prompt are all that separate two compaction
/// requests in the same conversation.
pub fn synthetic_message_id(
    conversation_key: &str,
    prompt_block: &[u8],
    messages: usize,
) -> String {
    let mut lineage = Sha256::new();
    lineage.update(conversation_key.as_bytes());
    let lineage = hex16(&lineage.finalize());

    let mut request = Sha256::new();
    request.update(prompt_block);
    request.update(messages.to_le_bytes());
    let request = &hex16(&request.finalize())[..8];

    format!("msg_ck{lineage}{request}")
}

fn hex16(digest: &[u8]) -> String {
    digest
        .iter()
        .take(8)
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

/// The headers to answer a compaction request with.
pub fn response_headers() -> Vec<(String, String)> {
    vec![
        (
            "content-type".to_string(),
            "text/event-stream; charset=utf-8".to_string(),
        ),
        ("cache-control".to_string(), "no-cache".to_string()),
    ]
}

/// Build the streamed reply.
///
/// `model` is echoed from the request so the harness sees an answer from the model it
/// asked, and the token counts describe this reply rather than the request that prompted
/// it: the request was never sent anywhere, so reporting its size would overstate what the
/// conversation has spent.
pub fn synthesize(model: &str, message_id: &str) -> Vec<u8> {
    let summary = PLACEHOLDER_SUMMARY;
    let mut out = String::new();

    let start = json!({
        "type": "message_start",
        "message": {
            "id": message_id,
            "type": "message",
            "role": "assistant",
            "model": model,
            "content": [],
            "stop_reason": null,
            "stop_sequence": null,
            "usage": {"input_tokens": 0, "output_tokens": 0}
        }
    });
    frame(&mut out, "message_start", &start.to_string());

    let block_start = json!({
        "type": "content_block_start",
        "index": 0,
        "content_block": {"type": "text", "text": ""}
    });
    frame(&mut out, "content_block_start", &block_start.to_string());
    frame(&mut out, "ping", &json!({"type": "ping"}).to_string());

    let delta = json!({
        "type": "content_block_delta",
        "index": 0,
        "delta": {"type": "text_delta", "text": summary}
    });
    frame(&mut out, "content_block_delta", &delta.to_string());

    let block_stop = json!({"type": "content_block_stop", "index": 0});
    frame(&mut out, "content_block_stop", &block_stop.to_string());

    // Output tokens are unknown without a tokenizer and are reported as zero rather than
    // guessed: an invented count would be indistinguishable from a measured one to
    // everything downstream that reads usage.
    let message_delta = json!({
        "type": "message_delta",
        "delta": {"stop_reason": "end_turn", "stop_sequence": null},
        "usage": {"output_tokens": 0}
    });
    frame(&mut out, "message_delta", &message_delta.to_string());
    frame(
        &mut out,
        "message_stop",
        &json!({"type": "message_stop"}).to_string(),
    );

    out.into_bytes()
}

fn frame(out: &mut String, event: &str, data: &str) {
    out.push_str("event: ");
    out.push_str(event);
    out.push_str("\ndata: ");
    out.push_str(data);
    out.push_str("\n\n");
}

#[cfg(test)]
mod tests {
    /// The reply survives the extraction the harness performs on it.
    ///
    /// The harness does not use the reply verbatim. It strips one pair of tags, unwraps a
    /// second, and collapses blank lines, and only then stores the result as the whole prior
    /// conversation. A reply that came through that as nothing would be rejected as empty,
    /// and one that came through with its tags intact would show them to the model.
    ///
    /// The summary text is prose, and prose gets reworded. This reimplements both steps so a
    /// reword that drops the tags fails here rather than in a live session, where the symptom
    /// is a refused summary and no indication of why.
    #[test]
    fn the_reply_survives_the_extraction_performed_on_it() {
        let unwrapped = harness_extraction(PLACEHOLDER_SUMMARY);

        assert!(
            !unwrapped.trim().is_empty(),
            "extraction left nothing, which the harness refuses as an empty summary"
        );
        assert!(
            !unwrapped.contains("<summary>") && !unwrapped.contains("</summary>"),
            "tags survived extraction and would be shown to the model: {unwrapped}"
        );
        assert!(
            unwrapped.contains("preserved"),
            "the substance of the reply did not survive extraction: {unwrapped}"
        );
        // The assertions above hold for untagged text as well, so on their own they would
        // not notice the tags going missing. This is the one that does: only a tagged reply
        // is rewritten by the unwrap, and an untagged one is returned exactly as sent.
        assert!(
            unwrapped.starts_with("Summary: "),
            "the reply was not recognised as a summary and only came through the fallback \
             for unrecognised replies: {unwrapped}"
        );

        // Control on the same helper: untagged input is not treated as a summary and comes
        // back exactly as sent. This is what makes the check above meaningful -- it shows the
        // helper distinguishes the two, rather than rewriting whatever it is given.
        let untagged = harness_extraction("plain text with no tags");
        assert_eq!(
            untagged, "plain text with no tags",
            "the extraction is not behaving as the harness's does"
        );
    }

    /// The two transforms the harness applies to a summary before storing it.
    fn harness_extraction(reply: &str) -> String {
        let mut text = reply.to_string();
        if let (Some(open), Some(close)) = (text.find("<analysis>"), text.find("</analysis>")) {
            if open < close {
                text.replace_range(open..close + "</analysis>".len(), "");
            }
        }
        if let (Some(open), Some(close)) = (text.find("<summary>"), text.find("</summary>")) {
            if open < close {
                let inner = text[open + "<summary>".len()..close].trim().to_string();
                text.replace_range(
                    open..close + "</summary>".len(),
                    &format!("Summary: {inner}"),
                );
            }
        }
        text.trim().to_string()
    }

    use super::*;

    /// The harness reads this with the same parser it uses for real replies, so the reply
    /// has to carry the frames that parser requires — in particular the terminal one,
    /// whose absence is what a truncated stream looks like.
    #[test]
    fn the_reply_carries_the_frames_a_reader_of_real_replies_requires() {
        let body = synthesize("claude-sonnet-5", "msg_ck0000000000000000000000");
        let text = String::from_utf8(body).unwrap();

        for required in [
            "event: message_start",
            "event: content_block_start",
            "event: content_block_delta",
            "event: content_block_stop",
            "event: message_delta",
            "event: message_stop",
        ] {
            assert!(text.contains(required), "missing frame: {required}");
        }

        let stop = text.find("event: message_stop").unwrap();
        let start = text.find("event: message_start").unwrap();
        assert!(stop > start, "the terminal frame must come last");
    }

    #[test]
    fn every_frame_carries_parseable_data() {
        let body = synthesize("claude-sonnet-5", "msg_ck0000000000000000000000");
        let text = String::from_utf8(body).unwrap();

        let mut seen = 0;
        for block in text.split("\n\n").filter(|b| !b.trim().is_empty()) {
            let data = block
                .lines()
                .find_map(|line| line.strip_prefix("data: "))
                .unwrap_or_else(|| panic!("frame without data: {block}"));
            serde_json::from_str::<serde_json::Value>(data)
                .unwrap_or_else(|e| panic!("unparseable frame data: {e} in {data}"));
            seen += 1;
        }
        assert_eq!(seen, 7, "frame count changed");
    }

    /// Checked against a reader written independently of this one.
    ///
    /// The tests above compare the reply against the same understanding that produced it,
    /// so they cannot catch a mistake in that understanding. The response-stream parser is
    /// a stricter, separately written reader of the same format: it rejects unknown event
    /// kinds, unterminated streams, and unfinished blocks. Accepting this reply is
    /// therefore evidence the reply is well formed, rather than merely self-consistent.
    ///
    /// The control matters as much as the check: a reader that accepted anything would
    /// pass this silently, so a deliberately broken stream must be rejected first.
    #[test]
    fn an_independent_reader_of_this_format_accepts_the_reply() {
        use crate::reduce_intercept::parse_reduce_calls;

        let body = synthesize("claude-sonnet-5", "msg_ck0000000000000000000000");
        let text = String::from_utf8(body).unwrap();

        // Control: the reader must reject a stream missing its terminal frame, or its
        // acceptance below would mean nothing. The terminal frame is identified by the
        // type inside the data line rather than by the event line, so breaking the latter
        // would leave the stream intact and the control would prove nothing.
        let terminal = r#"{"type":"message_stop"}"#;
        assert!(text.contains(terminal), "the reply lost its terminal frame");
        let truncated = text.replace(terminal, r#"{"type":"nothing"}"#);
        assert!(
            !truncated.contains(terminal),
            "the control did not actually remove the terminal frame"
        );
        assert!(
            parse_reduce_calls(&truncated, "irrelevant").is_err(),
            "the reader accepted a broken stream, so it cannot vouch for a sound one"
        );

        let parsed = parse_reduce_calls(&text, "irrelevant");
        assert!(
            parsed.is_ok(),
            "an independent reader rejected the reply: {:?}",
            parsed.err()
        );
        assert!(
            parsed.unwrap().is_empty(),
            "the reply must not look like a tool call to anything reading it"
        );
    }

    #[test]
    fn the_summary_reaches_the_reader_as_text() {
        let body = synthesize("m", "msg_ck1");
        let text = String::from_utf8(body).unwrap();
        // Spelled out here rather than read from PLACEHOLDER_SUMMARY, because the reply is
        // assembled by splitting that text across streamed frames. Checking the assembled
        // output against the same constant it was built from would pass however it had been
        // split; a literal catches a split that leaves the sentence broken in the middle.
        assert!(text.contains("Conversation history compacted and preserved by Magic Context."));
        assert!(text.contains(r#""type":"text_delta""#));
    }

    #[test]
    fn the_requested_model_is_echoed_back() {
        let body = synthesize("claude-opus-9", "msg_ck1");
        let text = String::from_utf8(body).unwrap();
        assert!(text.contains(r#""model":"claude-opus-9""#));
    }

    /// Two different conversations must not be handed the same id, or anything correlating
    /// replies to conversations would merge them.
    #[test]
    fn separate_conversations_get_separate_ids() {
        let a = synthetic_message_id("session-a", b"prompt", 10);
        let b = synthetic_message_id("session-b", b"prompt", 10);
        assert_ne!(a, b);
    }

    /// Within one conversation the id still has to distinguish one request from the next,
    /// since a conversation can be summarised more than once.
    #[test]
    fn successive_requests_in_one_conversation_get_separate_ids() {
        let first = synthetic_message_id("session-a", b"prompt", 10);
        let longer = synthetic_message_id("session-a", b"prompt", 24);
        let other_prompt = synthetic_message_id("session-a", b"different prompt", 10);
        assert_ne!(first, longer);
        assert_ne!(first, other_prompt);
    }

    /// The same request answered twice must produce the same id, so a retry is
    /// recognisable as the same answer rather than a new one.
    #[test]
    fn the_same_request_produces_the_same_id() {
        let once = synthetic_message_id("session-a", b"prompt", 10);
        let twice = synthetic_message_id("session-a", b"prompt", 10);
        assert_eq!(once, twice);
    }

    /// The first half must be derivable by anything that knows the conversation, which is
    /// what lets a reader confirm the reply belongs to the conversation it claims.
    #[test]
    fn the_leading_half_is_derived_from_the_conversation_alone() {
        let a = synthetic_message_id("session-a", b"prompt", 10);
        let b = synthetic_message_id("session-a", b"another", 99);
        assert_eq!(a[..19], b[..19], "the conversation half must not vary");
        assert_ne!(a, b, "the request half must vary");
    }
}
