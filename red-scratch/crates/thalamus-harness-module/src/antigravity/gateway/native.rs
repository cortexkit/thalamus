//! The native Cloud Code request the Antigravity agent's own client sends, built around a
//! rendered Gemini body. The agent in gateway mode sends us a plain Gemini request; Google
//! expects the client's envelope around it. Key order and every label follow the agent's
//! client (agy 1.5.23, as antigravity-auth's `agy-request-metadata.ts` copies it).

use serde::Serialize;
use serde_json::Value;
use sha2::{Digest, Sha256};

use super::Refusal;

/// The trajectory source the agent's command-line client names on every request.
const TRAJECTORY_SOURCE: &str = "CORTEX_TRAJECTORY_SOURCE_CLI";

/// The signed 64-bit FNV-1a hash of `text`'s UTF-8 bytes: the agent's numeric session id
/// for a conversation, which it derives from the conversation id.
fn fnv1a64_signed(text: &str) -> i64 {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for byte in text.bytes() {
        hash ^= u64::from(byte);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    i64::from_ne_bytes(hash.to_ne_bytes())
}

/// The ids every request of one session carries upstream. They are derived from the session,
/// so a module restart continues the same conversation rather than starting a new one.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Conversation {
    cascade: String,
    trajectory: String,
    session_number: String,
}

impl Conversation {
    pub(super) fn for_session(session_ref: &str) -> Self {
        let cascade = derived_uuid("cascade", session_ref);
        Self {
            session_number: fnv1a64_signed(&cascade).to_string(),
            trajectory: derived_uuid("trajectory", session_ref),
            cascade,
        }
    }

    /// A fork of the session: in the session's conversation, on a trajectory of its own.
    pub(super) fn for_fork(session_ref: &str, fork: &str) -> Self {
        Self {
            trajectory: derived_uuid("trajectory", fork),
            ..Self::for_session(session_ref)
        }
    }
}

/// A version-4-shaped uuid from a hash of `purpose` and `session_ref`.
fn derived_uuid(purpose: &str, session_ref: &str) -> String {
    let digest = Sha256::new()
        .chain_update("thalamus-antigravity\0")
        .chain_update(purpose)
        .chain_update("\0")
        .chain_update(session_ref)
        .finalize();
    let mut bytes = [0u8; 16];
    bytes.copy_from_slice(&digest[..16]);
    uuid::Builder::from_random_bytes(bytes)
        .into_uuid()
        .hyphenated()
        .to_string()
}

/// One request's place in its conversation. A retry of a request keeps its step; only a
/// new request (a tool continuation included) takes the next one.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Step {
    /// The Unix time in milliseconds the request was built, rising strictly within a
    /// conversation.
    pub at_ms: u64,
    /// The zero-based step counter.
    pub index: u64,
}

impl Step {
    /// The step after `last`, built at `now_ms`, or the first step.
    pub(super) fn next(last: Option<Step>, now_ms: u64) -> Self {
        match last {
            Some(last) => Self {
                at_ms: now_ms.max(last.at_ms.saturating_add(1)),
                index: last.index.saturating_add(1),
            },
            None => Self {
                at_ms: now_ms,
                index: 0,
            },
        }
    }
}

#[derive(Serialize)]
struct Envelope<'a, J: ?Sized> {
    project: &'a str,
    #[serde(rename = "requestId")]
    request_id: String,
    request: Inner<'a, J>,
    model: &'a str,
    #[serde(rename = "userAgent")]
    user_agent: &'static str,
    #[serde(rename = "requestType")]
    request_type: &'static str,
}

#[derive(Serialize)]
struct Inner<'a, J: ?Sized> {
    contents: &'a J,
    #[serde(rename = "systemInstruction", skip_serializing_if = "Option::is_none")]
    system_instruction: Option<&'a J>,
    #[serde(skip_serializing_if = "Option::is_none")]
    tools: Option<&'a J>,
    labels: Labels<'a>,
    #[serde(rename = "generationConfig", skip_serializing_if = "Option::is_none")]
    generation_config: Option<&'a J>,
    #[serde(rename = "sessionId")]
    session_id: &'a str,
}

#[derive(Serialize)]
struct Labels<'a> {
    cascade_id: &'a str,
    last_step_index: String,
    model_enum: &'a str,
    request_id: String,
    root_cascade_id: &'a str,
    trajectory_id: &'a str,
    trajectory_source: &'static str,
    used_claude: &'static str,
    used_claude_conservative: &'static str,
    used_non_gemini_model: &'static str,
}

/// The native request body for `body` (a rendered Gemini request) on route `route_id`,
/// whose server-side model placeholder is `model_enum`.
pub(super) fn envelope(
    project: &str,
    route_id: &str,
    model_enum: &str,
    body: &Value,
    conversation: &Conversation,
    step: Step,
) -> Result<Vec<u8>, Refusal> {
    let contents = body
        .get("contents")
        .filter(|contents| contents.is_array())
        .ok_or_else(|| Refusal::invalid("the request has no contents"))?;
    enveloped(
        project,
        route_id,
        model_enum,
        contents,
        |name| body.get(name),
        conversation,
        step,
    )
}

/// The native request body around `contents` and the other members of a rendered request,
/// read by name. A fork's request has them as text, a chat's as values.
pub(super) fn enveloped<'a, J: Serialize + ?Sized + 'a>(
    project: &str,
    route_id: &str,
    model_enum: &str,
    contents: &'a J,
    member: impl Fn(&str) -> Option<&'a J>,
    conversation: &Conversation,
    step: Step,
) -> Result<Vec<u8>, Refusal> {
    let (claude, non_gemini) = family(route_id);
    let envelope = Envelope {
        project,
        request_id: format!(
            "agent/{}/{}/{}/{}",
            conversation.cascade,
            step.at_ms,
            conversation.trajectory,
            step.index.saturating_add(1)
        ),
        request: Inner {
            contents,
            system_instruction: member("systemInstruction"),
            tools: member("tools"),
            labels: Labels {
                cascade_id: &conversation.cascade,
                last_step_index: step.index.to_string(),
                model_enum,
                request_id: format!("{}-{}", conversation.trajectory, step.index),
                root_cascade_id: &conversation.cascade,
                trajectory_id: &conversation.trajectory,
                trajectory_source: TRAJECTORY_SOURCE,
                used_claude: claude,
                used_claude_conservative: "false",
                used_non_gemini_model: non_gemini,
            },
            generation_config: member("generationConfig"),
            session_id: &conversation.session_number,
        },
        model: route_id,
        user_agent: "antigravity",
        request_type: "agent",
    };
    serde_json::to_vec(&envelope).map_err(|_| Refusal::invalid("the request could not be encoded"))
}

/// The `used_claude` and `used_non_gemini_model` labels for a route.
fn family(route_id: &str) -> (&'static str, &'static str) {
    if route_id.starts_with("claude") {
        ("true", "true")
    } else if route_id.starts_with("gemini") {
        ("false", "false")
    } else {
        ("false", "true")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    /// antigravity-auth's vectors (`agy-request-metadata.test.ts` lines 41-42 and 108-117).
    #[test]
    fn the_session_number_matches_the_agents_client() {
        assert_eq!(fnv1a64_signed(""), -3_750_763_034_362_895_579);
        assert_eq!(fnv1a64_signed("hello"), -6_615_550_055_289_275_125);
        assert_eq!(fnv1a64_signed("conversation-id"), -407_232_759_133_396_124);
    }

    #[test]
    fn a_sessions_ids_are_stable_and_distinct() {
        let a = Conversation::for_session("s1");
        assert_eq!(a, Conversation::for_session("s1"));
        assert_ne!(a, Conversation::for_session("s2"));
        assert_ne!(a.cascade, a.trajectory);
        assert_eq!(a.session_number, fnv1a64_signed(&a.cascade).to_string());
        assert!(uuid::Uuid::parse_str(&a.cascade).is_ok());
    }

    #[test]
    fn steps_rise_strictly_even_within_a_millisecond() {
        let first = Step::next(None, 1_000);
        assert_eq!(
            first,
            Step {
                at_ms: 1_000,
                index: 0
            }
        );
        let same_ms = Step::next(Some(first), 1_000);
        assert_eq!(
            same_ms,
            Step {
                at_ms: 1_001,
                index: 1
            }
        );
        let later = Step::next(Some(same_ms), 5_000);
        assert_eq!(
            later,
            Step {
                at_ms: 5_000,
                index: 2
            }
        );
    }

    /// The envelope has the capture's keys in the capture's order, top level, request and
    /// labels alike.
    #[test]
    fn the_envelope_follows_the_agents_key_order() {
        let conversation = Conversation {
            cascade: "c".into(),
            trajectory: "t".into(),
            session_number: "-1".into(),
        };
        let body = json!({
            "contents": [{"role": "user", "parts": [{"text": "hi"}]}],
            "generationConfig": {"maxOutputTokens": 10},
            "systemInstruction": {"parts": [{"text": "sys"}]},
            "tools": [],
        });
        let bytes = envelope(
            "proj",
            "gemini-4-neon-high",
            "MODEL_PLACEHOLDER_M532",
            &body,
            &conversation,
            Step {
                at_ms: 1_700_000_000_000,
                index: 2,
            },
        )
        .unwrap();
        let text = String::from_utf8(bytes).unwrap();
        assert_eq!(
            text,
            concat!(
                r#"{"project":"proj","requestId":"agent/c/1700000000000/t/3","request":{"#,
                r#""contents":[{"parts":[{"text":"hi"}],"role":"user"}],"#,
                r#""systemInstruction":{"parts":[{"text":"sys"}]},"tools":[],"#,
                r#""labels":{"cascade_id":"c","last_step_index":"2","model_enum":"MODEL_PLACEHOLDER_M532","#,
                r#""request_id":"t-2","root_cascade_id":"c","trajectory_id":"t","#,
                r#""trajectory_source":"CORTEX_TRAJECTORY_SOURCE_CLI","used_claude":"false","#,
                r#""used_claude_conservative":"false","used_non_gemini_model":"false"},"#,
                r#""generationConfig":{"maxOutputTokens":10},"sessionId":"-1"},"#,
                r#""model":"gemini-4-neon-high","userAgent":"antigravity","requestType":"agent"}"#,
            )
        );
    }

    #[test]
    fn a_request_without_contents_is_refused() {
        let conversation = Conversation::for_session("s");
        let step = Step::next(None, 1);
        assert!(envelope("p", "gemini-x", "M", &json!({}), &conversation, step).is_err());
    }
}
