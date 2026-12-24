use super::*;
use crate::claude_code::gateway::GatewaySessions;
use crate::claude_code::gateway::{AdmittedRun, HostedSession, RenderPlan};
use crate::routing::Admission;
use serde_json::json;

/// A module hosting the sessions it lists.
struct Hosting(Mutex<Vec<String>>);

#[async_trait::async_trait]
impl GatewaySessions for Hosting {
    fn session(&self, _claude_session_id: &str) -> Option<HostedSession> {
        None
    }

    fn admitted_run(&self, _: &str) -> Result<Option<AdmittedRun>, &'static str> {
        Ok(Some(AdmittedRun::default()))
    }

    fn hosts(&self, session_ref: &str) -> bool {
        self.0
            .lock()
            .unwrap()
            .iter()
            .any(|hosted| hosted == session_ref)
    }

    async fn account_for(&self, _: &str, _: &str, _: &str, _: u64) -> Admission {
        Admission::NoRouter
    }

    async fn main_account_for(
        &self,
        session_ref: &str,
        _run_id: &str,
        _messages_digest: &str,
        provider: &str,
        model: &str,
        hold_wait_max_s: u64,
    ) -> Admission {
        self.account_for(session_ref, provider, model, hold_wait_max_s)
            .await
    }

    async fn spend_gate(
        &self,
        _session_ref: &str,
        _run_id: &str,
        _messages_digest: &str,
        _credential_id: Option<&str>,
    ) -> crate::claude_code::spend_gate::Answer {
        crate::claude_code::spend_gate::Answer::Forward { step_token: None }
    }

    fn spend_paused(&self, _session_ref: &str) {}

    async fn route_account(&self, _session_ref: &str, _request: Value) -> Value {
        Value::Null
    }

    async fn render_plan(
        &self,
        _session_ref: &str,
        _request: &super::super::MainRequest<'_>,
    ) -> RenderPlan {
        RenderPlan::AsWritten
    }
}

fn hosting(sessions: &[&str]) -> Hosting {
    Hosting(Mutex::new(
        sessions.iter().map(|s| (*s).to_owned()).collect(),
    ))
}

fn request(sent_at_ms: u64) -> KeptRequest {
    let mut headers = HeaderMap::new();
    headers.insert("x-api-key", "thalamus-launch-secret".parse().unwrap());
    headers.insert("authorization", "Bearer secret".parse().unwrap());
    headers.insert("anthropic-beta", "a-beta".parse().unwrap());
    KeptRequest::new(
        Bytes::from(format!("{{\"n\":{sent_at_ms}}}")),
        &headers,
        "/v1/messages?beta=true",
        "claude-haiku-5-5",
        sent_at_ms,
        Account {
            credential_id: "c".into(),
            account_id: "a".into(),
            plan_tier: None,
            routing: None,
        },
    )
}

/// A session keeps its last eight requests, oldest dropped first, and the base of a moment
/// is the newest one sent at or before it. A moment older than every kept request has no
/// base: a newer request never stands in for it.
#[test]
fn a_session_keeps_its_last_eight_requests_and_a_base_is_the_newest_by_then() {
    let kept = Kept::default();
    let sessions = hosting(&["s"]);
    for at in 1..=10 {
        kept.keep(|kept| sessions.hosts(kept), "s", request(at * 100));
    }
    assert_eq!(
        kept.sent_at("s"),
        (3..=10).map(|at| at * 100).collect::<Vec<_>>()
    );
    assert_eq!(kept.base("s", 550).unwrap().sent_at_ms, 500);
    assert_eq!(kept.base("s", 500).unwrap().sent_at_ms, 500);
    assert_eq!(kept.base("s", 5_000).unwrap().sent_at_ms, 1_000);
    assert!(
        kept.base("s", 299).is_none(),
        "the requests of then are gone"
    );
    assert!(kept.base("other", 5_000).is_none());
    assert_eq!(kept.newest_model("s").as_deref(), Some("claude-haiku-5-5"));
}

/// A chat with photos sends all of them again with each request. They are kept once, each
/// request still reads as it was sent, and together a chat's requests stay within 64 MiB: the
/// oldest go first, and one that is too large by itself isn't kept.
#[test]
fn a_photo_is_kept_once_and_a_chats_requests_stay_within_their_memory() {
    const MIB: usize = 1024 * 1024;
    let kept = Kept::default();
    let sessions = hosting(&["s"]);
    let photo = |letter: &str, mib: usize| letter.repeat(mib * MIB);
    let send = |at: u64, photos: &[&String]| {
        let body = json!({"n": at, "photos": photos}).to_string();
        let mut request = request(at);
        request.body = Bytes::from(body.clone()).into();
        kept.keep(|kept| sessions.hosts(kept), "s", request);
        body
    };
    let (a, b) = (photo("A", 20), photo("B", 20));
    let bodies: Vec<_> = (1..=8)
        .map(|at| send(at, &[&a, &b][..if at < 3 { 1 } else { 2 }]))
        .collect();
    // Copies of their own would be 280 MiB.
    assert_eq!(kept.sent_at("s"), (1..=8).collect::<Vec<_>>());
    for (at, body) in (1..).zip(&bodies) {
        assert!(kept.base("s", at).unwrap().body.whole() == body, "{at}");
    }
    let c = photo("C", 30);
    send(9, &[&b, &c]);
    assert_eq!(
        kept.sent_at("s"),
        [9],
        "the others need the first photo too"
    );
    send(10, &[&photo("D", 65)]);
    assert!(kept.base("s", 10).is_none());
}

/// A kept request holds no credential Claude Code sent, and the rest of its headers.
#[test]
fn a_kept_request_holds_no_credential() {
    let kept = request(1);
    assert!(kept.headers.get("x-api-key").is_none());
    assert!(kept.headers.get("authorization").is_none());
    assert_eq!(kept.headers["anthropic-beta"], "a-beta");
}

/// A session the module no longer hosts loses its requests when another session keeps
/// one; a session the module still hosts keeps them, also with no process running. And
/// the module's own word that a session is gone drops them at once.
#[test]
fn a_session_no_longer_hosted_loses_its_requests() {
    let kept = Kept::default();
    let sessions = hosting(&["a", "b"]);
    kept.keep(|kept| sessions.hosts(kept), "a", request(1));
    kept.keep(|kept| sessions.hosts(kept), "b", request(2));
    sessions.0.lock().unwrap().retain(|s| s != "a");
    kept.keep(|kept| sessions.hosts(kept), "b", request(3));
    assert!(kept.sent_at("a").is_empty());
    assert_eq!(kept.sent_at("b"), [2, 3]);
    kept.forget("b");
    assert!(kept.sent_at("b").is_empty());
}

/// A session that has sent nothing for an hour keeps only its newest request once another
/// session sends; a session that sent within the hour keeps all of its requests.
#[test]
fn an_idle_session_keeps_only_its_newest_request() {
    let hour = 60 * 60 * 1_000;
    let kept = Kept::default();
    let sessions = hosting(&["idle", "recent", "busy"]);
    for at in 1..=3 {
        kept.keep(|kept| sessions.hosts(kept), "idle", request(at));
        kept.keep(|kept| sessions.hosts(kept), "recent", request(hour + at));
    }
    kept.keep(|kept| sessions.hosts(kept), "busy", request(hour + 10));
    assert_eq!(kept.sent_at("idle"), [3]);
    assert_eq!(kept.sent_at("recent"), [hour + 1, hour + 2, hour + 3]);
    assert_eq!(kept.base("idle", 2 * hour).unwrap().sent_at_ms, 3);
}

fn reply(blocks: Value, stop: &str, complete: bool, ended_at_ms: u64) -> KeptReply {
    KeptReply {
        blocks: blocks.as_array().unwrap().clone(),
        stop_reason: Some(stop.to_owned()),
        complete,
        ended_at_ms,
    }
}

/// The head's answer joins a fork's request only when it was whole by the fork's
/// preparation, ended its turn and makes no tool call.
#[test]
fn the_heads_answer_joins_only_when_whole_by_then_finished_and_without_a_tool_call() {
    let text = json!([{"type": "text", "text": "done"}]);
    let cases = [
        (reply(text.clone(), "end_turn", true, 150), 200, true),
        (reply(text.clone(), "end_turn", true, 200), 200, true),
        // Still streaming at the preparation.
        (reply(text.clone(), "end_turn", true, 250), 200, false),
        // Cut before its end.
        (reply(text.clone(), "end_turn", false, 150), 200, false),
        (reply(text.clone(), "max_tokens", true, 150), 200, false),
        (
            reply(
                json!([{"type": "text", "text": "Calling."},
                    {"type": "tool_use", "id": "t", "name": "echo", "input": {}}]),
                "tool_use",
                true,
                150,
            ),
            200,
            false,
        ),
    ];
    for (at, (kept_reply, prepared_at, joins)) in cases.into_iter().enumerate() {
        let kept = request(100);
        kept.finished(kept_reply.clone());
        assert_eq!(
            kept.answer_by(prepared_at).is_some(),
            joins,
            "case {at}: {kept_reply:?}"
        );
    }
    let unanswered = request(100);
    assert!(unanswered.answer_by(1_000).is_none(), "no reply yet");
    // Only the first end counts.
    let kept = request(100);
    kept.finished(reply(text.clone(), "end_turn", true, 150));
    kept.finished(reply(json!([]), "max_tokens", false, 160));
    assert_eq!(kept.answer_by(200), Some(text.as_array().unwrap().clone()));
}

const STREAM: &str = concat!(
    "event: message_start\n",
    "data: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_f\",\"type\":\"message\",\"role\":\"assistant\",\"content\":[],\"usage\":{\"input_tokens\":12,\"cache_read_input_tokens\":900,\"cache_creation_input_tokens\":30,\"cache_creation\":{\"ephemeral_5m_input_tokens\":10,\"ephemeral_1h_input_tokens\":20},\"output_tokens\":1}}}\n\n",
    "data: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"thinking\",\"thinking\":\"\",\"signature\":\"\"}}\n\n",
    "data: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"thinking_delta\",\"thinking\":\"Let me \"}}\n\n",
    "data: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"thinking_delta\",\"thinking\":\"see.\"}}\n\n",
    "data: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"signature_delta\",\"signature\":\"sig\"}}\n\n",
    "data: {\"type\":\"content_block_start\",\"index\":1,\"content_block\":{\"type\":\"text\",\"text\":\"\",\"citations\":null}}\n\n",
    "data: {\"type\":\"content_block_delta\",\"index\":1,\"delta\":{\"type\":\"text_delta\",\"text\":\"Calling \"}}\n\n",
    "data: {\"type\":\"content_block_delta\",\"index\":1,\"delta\":{\"type\":\"text_delta\",\"text\":\"echo.\"}}\n\n",
    "data: {\"type\":\"content_block_start\",\"index\":2,\"content_block\":{\"type\":\"tool_use\",\"id\":\"toolu_1\",\"name\":\"echo\",\"input\":{}}}\n\n",
    "data: {\"type\":\"content_block_delta\",\"index\":2,\"delta\":{\"type\":\"input_json_delta\",\"partial_json\":\"{\\\"text\\\": \"}}\n\n",
    "data: {\"type\":\"content_block_delta\",\"index\":2,\"delta\":{\"type\":\"input_json_delta\",\"partial_json\":\"\\\"hi\\\"}\"}}\n\n",
    "data: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"tool_use\"},\"usage\":{\"output_tokens\":40}}\n\n",
    "data: {\"type\":\"message_stop\"}",
);

/// A stream cut anywhere is put together into the same blocks, usage and end.
#[test]
fn a_streamed_reply_is_assembled_however_its_bytes_are_cut() {
    for chunk in [1, 7, 64, STREAM.len()] {
        let mut assembler = Assembler::default();
        for piece in STREAM.as_bytes().chunks(chunk) {
            assembler.feed(piece);
        }
        assembler.end();
        assert_eq!(
            assembler.blocks(),
            [
                json!({"type": "thinking", "thinking": "Let me see.", "signature": "sig"}),
                json!({"type": "text", "text": "Calling echo."}),
                json!({"type": "tool_use", "id": "toolu_1", "name": "echo", "input": {"text": "hi"}}),
            ],
            "cut every {chunk} bytes"
        );
        assert!(assembler.complete);
        assert!(!assembler.errored);
        assert_eq!(assembler.stop_reason.as_deref(), Some("tool_use"));
        assert_eq!(assembler.message_id.as_deref(), Some("msg_f"));
        assert_eq!(
            assembler.usage,
            ReplyUsage {
                input: Some(12),
                output: Some(40),
                cache_read: Some(900),
                cache_write: Some(30),
                cache_write_5m: Some(10),
                cache_write_1h: Some(20),
            }
        );
    }
}

/// A stream with an error event, or one that stops before its `message_stop`, is not whole.
#[test]
fn an_error_or_an_early_end_is_not_a_whole_reply() {
    let mut errored = Assembler::default();
    errored.feed(b"data: {\"type\":\"error\",\"error\":{\"type\":\"overloaded_error\"}}\n\n");
    assert!(errored.errored);
    let mut early = Assembler::default();
    early.feed(&STREAM.as_bytes()[..STREAM.len() / 2]);
    early.end();
    assert!(!early.complete);
}
