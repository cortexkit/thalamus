//! The holder's control protocol: line-delimited JSON over the holder's loopback listener.
//!
//! On every connection the holder speaks first, with a challenge: a one-time nonce and the
//! protocol versions it serves. The client's first message names the version it chose and
//! answers the nonce with the secret ([`super::secret::proof`]); a later message on the same
//! connection needs no proof. A first message may be:
//! - `describe`: the record and whether the host lives. It needs the proof but no
//!   generation, attaches nothing and changes nothing; the holder answers and closes.
//! - `hello`: attach this module instance at a generation. The generation must exceed every
//!   generation attached before, except a reconnect of the same instance at the same
//!   generation. The holder revokes the instance attached before (its connection is closed)
//!   and answers `welcome`, with the host's end when it has ended. The
//!   connection then stays open as the attachment, and the holder sends the attached
//!   instance its `exit` notice when the host ends. A `hello` that asks to `confirm` is
//!   first answered `offered`, the holder's record as it stands, and the holder changes
//!   nothing until the instance answers `confirm`: the instance checks that it can serve
//!   the host before it attaches ([`super::compat`]), and an instance that can't simply
//!   closes the connection, leaving the holder's `highest_generation` as it was.
//! - `stop`, fenced: honoured only at the generation attached now; an earlier one is refused
//!   `stale_generation`. A module that has not said `hello` at that generation is refused
//!   `not_attached`.
//!
//! On the attachment the instance reaches its host only through the holder, in two kinds of
//! call:
//! - `subscribe`: the host's events, from a position the instance last took. The holder
//!   keeps a bounded buffer of events keyed by position; a position no longer in it, or a
//!   gap in the holder's own stream, is answered `catch_up`, and the instance reads the
//!   host's state in full before it goes on.
//! - `mutate`: for a host that speaks line records on its stdin and stdout (Pi), one line
//!   written to its stdin ([`super::rpc`]). Fenced by generation, and kept as an op record
//!   (`accepted`, `pending`, `done` or `unknown`) under the instance's op id. A later instance asking for the same
//!   op id gets the record's outcome, never a second send. An op whose outcome the holder
//!   couldn't confirm is `unknown`, and later work naming the same conflict key is refused
//!   until the instance `resolve`s it from what the host shows. An op marked `once` is one
//!   whose id is never sent again; its record is dropped once it is done
//!   ([`super::ops`]).
//!
//! The holder also serves the host's plugin on a loopback listener of its own, with a bearer
//! token, both stable for the host's life. It sends each plugin request to the attached
//! instance as `plugin_request`, tagged with the instance's generation, and takes back
//! `plugin_response` only at that generation; with no instance attached it answers the
//! plugin `503` `recovering`. Requests in flight when a newer instance attaches go to the
//! newer instance.
//!
//! `mutate` and `plugin_response` may also open a connection of their own, with the proof,
//! and are fenced by generation the same way.
//!
//! A host with an HTTP control listener is called through the holder's host-call listener
//! instead ([`super::proxy`]): `welcome` carries a bearer token for it that is good for that
//! instance's generation only. `read_grant` opens a connection that holds a read-only grant
//! for it, for a reader outside any module instance.
//!
//! The protocol is versioned and negotiated, because a holder outlives the module build that
//! launched it: a client picks a version from the challenge's list, and the holder refuses
//! one it doesn't serve with `protocol_unsupported`.

use super::record::{ExitReason, HolderRecord};
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt};

/// The control protocol version this build introduces.
pub const HOLDER_PROTOCOL: &str = "thalamus-holder/1";

/// The longest line either side accepts, so a confused peer can't make the other buffer
/// without bound.
pub const MAX_LINE: usize = 16 << 20;

/// How a holder's host ended, as its `exit` notice and its record say.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExitNotice {
    pub reason: ExitReason,
    /// The host's wait status, when its keeper reported one.
    #[serde(default)]
    pub status: Option<i32>,
}

/// What the holder sends.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum FromHolder {
    Challenge {
        nonce: String,
        protocols: Vec<String>,
        host_id: String,
    },
    Refused {
        code: String,
        message: String,
        /// The refused request's id, for a request on an attachment that carried one.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        id: Option<u64>,
    },
    Described {
        protocol: String,
        record: Box<HolderRecord>,
        host_alive: bool,
        #[serde(default)]
        exit: Option<ExitNotice>,
        /// How many op records the holder holds, of either kind.
        #[serde(default)]
        op_records: u64,
        /// How many of them are keyed, kept for the holder's life because their sender
        /// may name them again ([`OpRecord::once`]).
        #[serde(default)]
        kept_ops: u64,
    },
    /// The answer to a `hello` that asks to `confirm`: the record as it stands, before the
    /// holder changes anything.
    Offered {
        protocol: String,
        record: Box<HolderRecord>,
    },
    Welcome {
        protocol: String,
        generation: u64,
        record: Box<HolderRecord>,
        /// The host's end, once it has ended, whether or not an earlier attachment was
        /// sent it; the holder exits once it has delivered it.
        #[serde(default)]
        exit: Option<ExitNotice>,
        /// Op records not yet done, which pass to this instance.
        #[serde(default)]
        ops: Vec<OpRecord>,
        /// Where this instance makes its host calls, for a host with a control listener:
        /// the holder's host-call listener and a bearer token good for this generation only.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        proxy: Option<super::proxy::ProxyGrant>,
    },
    /// A read-only grant on the host-call listener, good while the connection that asked
    /// for it stays open.
    Granted {
        protocol: String,
        grant: super::proxy::ProxyGrant,
    },
    /// One of the host's events, at its position in the holder's stream.
    Event {
        position: u64,
        data: String,
    },
    /// The instance must read the host's state: the events it needs are no longer
    /// in the buffer (`evicted`), it never took any (`fresh`), or the holder's own stream
    /// had a gap (`gap`). A discarded oversized event can limit recovery to `session_id`.
    /// Events from `next` on follow.
    CatchUp {
        next: u64,
        reason: String,
        /// Absent means global recovery. Keep the existing variant so older readers,
        /// which ignore this member, still recover globally rather than miss the event.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        session_id: Option<String>,
    },
    /// A request the host's plugin made, for the attached instance to answer.
    PluginRequest {
        id: u64,
        generation: u64,
        method: String,
        path: String,
        #[serde(default)]
        headers: Vec<(String, String)>,
        /// Base64.
        #[serde(default)]
        body: String,
        /// The holder sent this request to an attachment before (the same instance before
        /// it reconnected, or an instance a newer one displaced) and never took an answer,
        /// so whatever it asks may already have been done once.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        resent: bool,
    },
    /// The answer to a request carrying an `id`.
    Reply {
        id: u64,
        #[serde(default)]
        result: serde_json::Value,
    },
    Exit(ExitNotice),
    /// A newer instance attached; this connection no longer speaks for the host.
    Revoked {
        generation: u64,
    },
}

/// Where an op record stands.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OpState {
    /// Taken, not yet sent to the host.
    Accepted,
    /// Sent to the host, its answer not yet in.
    Pending,
    /// The host answered; `result` holds the answer.
    Done,
    /// Sent, and its outcome couldn't be confirmed: it may have taken effect. Never sent
    /// again; work naming the same conflict key waits until the instance resolves it.
    Unknown,
}

/// A mutation the holder sent, or may have sent, to its host.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct OpRecord {
    pub op_id: String,
    pub fingerprint: String,
    #[serde(default)]
    pub conflict: Option<String>,
    pub state: OpState,
    #[serde(default)]
    pub result: Option<serde_json::Value>,
    /// The sender never names this op id again, so the record is dropped once the op is
    /// done. Unmarked, the op is keyed: its sender may ask for it again, from a later
    /// instance too, and its record is kept.
    #[serde(default)]
    pub once: bool,
    /// What the op is about in the host's own terms (for an OpenCode 2 input, the
    /// message id the module chose), so its outcome can be read from the host later. The
    /// holder keeps it and never interprets it.
    #[serde(default)]
    pub subject: Option<String>,
}

/// What a module instance sends.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ToHolder {
    /// Fault injection for real-host tests, absent from shipping holders.
    #[cfg(feature = "test-support")]
    CloseStdinForTest {
        id: u64,
        generation: u64,
    },
    /// A detached read-only grant for conformance tests, separate from any module
    /// instance. Never shipped.
    #[cfg(feature = "test-support")]
    ReadGrantForTest {
        id: u64,
        generation: u64,
    },
    Describe {
        protocol: String,
        proof: String,
    },
    Hello {
        protocol: String,
        proof: String,
        instance: String,
        generation: u64,
        /// Answer `offered` first and attach only on `confirm`.
        #[serde(default)]
        confirm: bool,
    },
    /// After `offered`: attach as the `hello` asked.
    Confirm,
    /// A read-only grant on the host-call listener, for a reader outside any module
    /// instance (an offline command). It attaches nothing and changes nothing; the grant
    /// ends when this connection closes.
    ReadGrant {
        protocol: String,
        proof: String,
    },
    Stop {
        #[serde(default)]
        protocol: Option<String>,
        #[serde(default)]
        proof: Option<String>,
        #[serde(default)]
        id: Option<u64>,
        reason: String,
        generation: u64,
    },
    /// The host's events after position `from`, or from a full catch-up when it is none.
    Subscribe {
        #[serde(default)]
        from: Option<u64>,
    },
    /// A mutation of the host, kept as op `op_id`: for a host that speaks line records,
    /// one line (method `LINE`, no path, the record as `body`). A host with a control
    /// listener is called through the host-call listener instead.
    Mutate {
        #[serde(default)]
        protocol: Option<String>,
        #[serde(default)]
        proof: Option<String>,
        id: u64,
        generation: u64,
        op_id: String,
        /// What the op does, so a reused op id asking for something else is refused.
        fingerprint: String,
        /// Work that must not run while an earlier op with the same key is `unknown`
        /// (a session's prompt, say).
        #[serde(default)]
        conflict: Option<String>,
        method: String,
        path: String,
        #[serde(default)]
        body: Option<serde_json::Value>,
        /// The sender never sends this op id again ([`OpRecord::once`]).
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        once: bool,
        /// What the op is about in the host's own terms ([`OpRecord::subject`]).
        #[serde(default, skip_serializing_if = "Option::is_none")]
        subject: Option<String>,
    },
    /// Op `op_id`'s record, once it is no longer pending.
    Op {
        id: u64,
        op_id: String,
    },
    /// The instance confirmed from the host what `unknown` op `op_id` did.
    Resolve {
        id: u64,
        generation: u64,
        op_id: String,
        outcome: serde_json::Value,
    },
    #[cfg(all(feature = "test-support", debug_assertions))]
    RefusePromptsForTest {
        id: u64,
        generation: u64,
    },
    /// The answer to plugin request `id`.
    PluginResponse {
        #[serde(default)]
        protocol: Option<String>,
        #[serde(default)]
        proof: Option<String>,
        id: u64,
        generation: u64,
        status: u16,
        #[serde(default)]
        headers: Vec<(String, String)>,
        /// Base64.
        #[serde(default)]
        body: String,
    },
}

#[cfg(all(test, not(feature = "test-support")))]
#[test]
fn the_prompt_connection_refusal_seam_is_absent_from_default_builds() {
    let error = serde_json::from_str::<ToHolder>(
        r#"{"type":"refuse_prompts_for_test","id":1,"generation":1}"#,
    )
    .unwrap_err();
    assert!(error.to_string().contains("unknown variant"), "{error}");
}

#[cfg(all(test, not(feature = "test-support")))]
#[test]
fn the_detached_read_grant_command_is_absent_from_default_builds() {
    let error =
        serde_json::from_str::<ToHolder>(r#"{"type":"read_grant_for_test","id":1,"generation":1}"#)
            .unwrap_err();
    assert!(error.to_string().contains("unknown variant"));
}

impl ToHolder {
    /// The protocol and proof a connection's first message must carry.
    pub fn credentials(&self) -> Option<(&str, &str)> {
        match self {
            Self::Describe { protocol, proof }
            | Self::ReadGrant { protocol, proof }
            | Self::Hello {
                protocol, proof, ..
            } => Some((protocol, proof)),
            Self::Stop {
                protocol: Some(protocol),
                proof: Some(proof),
                ..
            }
            | Self::Mutate {
                protocol: Some(protocol),
                proof: Some(proof),
                ..
            }
            | Self::PluginResponse {
                protocol: Some(protocol),
                proof: Some(proof),
                ..
            } => Some((protocol, proof)),
            _ => None,
        }
    }
}

/// Refusal codes.
pub mod code {
    pub const BAD_PROOF: &str = "bad_proof";
    pub const PROTOCOL_UNSUPPORTED: &str = "protocol_unsupported";
    pub const STALE_GENERATION: &str = "stale_generation";
    pub const NOT_ATTACHED: &str = "not_attached";
    pub const BAD_REQUEST: &str = "bad_request";
    pub const ENDING: &str = "ending";
    /// An earlier op naming the same conflict key is `unknown`.
    pub const BLOCKED_BY_UNKNOWN: &str = "blocked_by_unknown_op";
    /// The op id is taken by an op with another fingerprint.
    pub const OP_CONFLICT: &str = "op_conflict";
    pub const NO_SUCH_OP: &str = "no_such_op";
    /// The host's control listener isn't known (yet), or the holder has no host calls.
    pub const HOST_UNREACHABLE: &str = "host_unreachable";
    /// A host call on the host-call listener without a valid bearer token.
    pub const UNAUTHORIZED: &str = "unauthorized";
    /// A mutation on the host-call listener without its op id.
    pub const MISSING_OP: &str = "missing_op";
    /// A mutation under a read-only grant.
    pub const READ_ONLY: &str = "read_only";
    /// The mutation may have taken effect, and its answer is lost.
    pub const OUTCOME_UNKNOWN: &str = "outcome_unknown";
    /// The mutation never reached the host, so it had no effect.
    pub const NOT_SENT: &str = "not_sent";
}

/// Have `stream` send each line when it is written (`TCP_NODELAY`). A control connection
/// carries small lines both ways at any time: the host's events one way, requests and
/// their answers both ways. Left as it is, the system holds a small line back while an
/// earlier one is unacknowledged, and the other end delays that acknowledgement when it
/// has nothing to send. A setting that can't be made is left as it was: the connection
/// still works.
pub fn send_lines_at_once(stream: &tokio::net::TcpStream) {
    let _ = stream.set_nodelay(true);
}

/// Write `message` as one line.
pub async fn send<W: tokio::io::AsyncWrite + Unpin, M: Serialize>(
    writer: &mut W,
    message: &M,
) -> std::io::Result<()> {
    let mut line = serde_json::to_vec(message)?;
    line.push(b'\n');
    writer.write_all(&line).await?;
    writer.flush().await
}

/// Read one line and parse it; `None` at end of stream. A line longer than [`MAX_LINE`] or
/// one that doesn't parse is an error.
pub async fn receive<R: tokio::io::AsyncBufRead + Unpin, M: serde::de::DeserializeOwned>(
    reader: &mut R,
) -> std::io::Result<Option<M>> {
    receive_limited(reader, MAX_LINE).await
}

/// [`receive`] with a line no longer than `limit`: no more than `limit` bytes are buffered
/// before the line is refused.
pub async fn receive_limited<R: tokio::io::AsyncBufRead + Unpin, M: serde::de::DeserializeOwned>(
    reader: &mut R,
    limit: usize,
) -> std::io::Result<Option<M>> {
    let mut line = Vec::new();
    let read = (&mut *reader)
        .take(limit as u64 + 1)
        .read_until(b'\n', &mut line)
        .await?;
    if read == 0 {
        return Ok(None);
    }
    if line.len() > limit {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            ControlLineTooLong,
        ));
    }
    serde_json::from_slice(&line)
        .map(Some)
        .map_err(|error| std::io::Error::new(std::io::ErrorKind::InvalidData, error))
}

#[derive(Debug)]
pub(super) struct ControlLineTooLong;

impl std::fmt::Display for ControlLineTooLong {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("control line too long")
    }
}

impl std::error::Error for ControlLineTooLong {}

/// A reader of whole lines that keeps a partly read line between calls, so its
/// [`Self::receive`] can be a `select!` branch that loses to another one.
///
/// [`receive`] keeps the bytes it has read of a line in a buffer of its own. When it is a
/// `select!` branch and another branch wins after part of a line has arrived, that buffer
/// is dropped with the future, and the next call reads the rest of the line as if it were
/// a whole one: the line is lost and its tail doesn't parse. This reader keeps those bytes
/// until the rest of the line arrives.
#[derive(Debug)]
pub struct LineReader {
    line: Vec<u8>,
    limit: usize,
}

impl Default for LineReader {
    fn default() -> Self {
        Self::new(MAX_LINE)
    }
}

impl LineReader {
    /// A reader of lines no longer than `limit`.
    pub fn new(limit: usize) -> Self {
        Self {
            line: Vec::new(),
            limit,
        }
    }

    /// As [`receive_limited`], but cancel safe: a call dropped before its line is whole
    /// leaves what it read here for the next call.
    pub async fn receive<R: tokio::io::AsyncBufRead + Unpin, M: serde::de::DeserializeOwned>(
        &mut self,
        reader: &mut R,
    ) -> std::io::Result<Option<M>> {
        // The bound counts the bytes kept from earlier calls, so a line split across calls
        // is held to the same limit as one read at once.
        let room = (self.limit + 1).saturating_sub(self.line.len()) as u64;
        // `read_until` appends each byte it reads to `self.line` before it waits for more,
        // so a cancelled call loses nothing.
        let read = (&mut *reader)
            .take(room)
            .read_until(b'\n', &mut self.line)
            .await?;
        if read == 0 && self.line.is_empty() {
            return Ok(None);
        }
        let line = std::mem::take(&mut self.line);
        if line.len() > self.limit {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                ControlLineTooLong,
            ));
        }
        serde_json::from_slice(&line)
            .map(Some)
            .map_err(|error| std::io::Error::new(std::io::ErrorKind::InvalidData, error))
    }
}

#[cfg(test)]
mod tests {
    #[cfg(not(feature = "test-support"))]
    #[test]
    fn closing_stdin_for_a_test_is_unknown_without_test_support() {
        let error = serde_json::from_value::<super::ToHolder>(serde_json::json!({
            "type": "close_stdin_for_test", "id": 1, "generation": 1
        }))
        .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("unknown variant `close_stdin_for_test`"),
            "{error}"
        );
    }
    use super::*;

    #[tokio::test]
    async fn an_outbound_message_cannot_discard_a_partial_control_request() {
        let (mut module, holder) = tokio::io::duplex(128);
        let mut holder = tokio::io::BufReader::new(holder);
        let mut lines = LineReader::default();

        module.write_all(b"{\"type\":\"subscr").await.unwrap();
        tokio::select! {
            biased;
            request = lines.receive::<_, ToHolder>(&mut holder) => {
                panic!("a partial request was returned: {request:?}");
            }
            // Poll the read first, then let an available outbound message cancel it.
            () = std::future::ready(()) => {}
        }
        module.write_all(b"ibe\",\"from\":12}\n").await.unwrap();

        assert_eq!(
            lines.receive::<_, ToHolder>(&mut holder).await.unwrap(),
            Some(ToHolder::Subscribe { from: Some(12) })
        );
    }

    /// The wire names other builds read: a message's `type` and each field's name.
    #[test]
    fn messages_keep_their_wire_names() {
        let stop: ToHolder =
            serde_json::from_str(r#"{"type":"stop","reason":"disable","generation":4,"id":7}"#)
                .unwrap();
        assert_eq!(
            stop,
            ToHolder::Stop {
                protocol: None,
                proof: None,
                id: Some(7),
                reason: "disable".into(),
                generation: 4
            }
        );
        assert_eq!(stop.credentials(), None);
        let exit = serde_json::to_value(FromHolder::Exit(ExitNotice {
            reason: ExitReason::KeeperLost,
            status: Some(9),
        }))
        .unwrap();
        assert_eq!(
            exit,
            serde_json::json!({"type": "exit", "reason": "keeper_lost", "status": 9})
        );
        assert!(serde_json::from_str::<ToHolder>(r#"{"type":"reboot"}"#).is_err());
    }

    #[tokio::test]
    async fn a_scoped_catch_up_is_global_for_a_legacy_reader() {
        // This is the old wire variant. Its reader treated every decoded CatchUp as
        // global, ignoring unknown members; a new variant would instead fail decoding.
        #[derive(Debug, PartialEq, Deserialize)]
        #[serde(tag = "type", rename_all = "snake_case")]
        enum LegacyFromHolder {
            CatchUp { next: u64, reason: String },
        }
        let mut wire = Vec::new();
        send(
            &mut wire,
            &FromHolder::CatchUp {
                next: 8,
                reason: "gap".into(),
                session_id: Some("ses_a".into()),
            },
        )
        .await
        .unwrap();
        let legacy = receive::<_, LegacyFromHolder>(&mut wire.as_slice())
            .await
            .unwrap();
        assert_eq!(
            legacy,
            Some(LegacyFromHolder::CatchUp {
                next: 8,
                reason: "gap".into()
            })
        );
        let current = receive::<_, FromHolder>(
            &mut &b"{\"type\":\"catch_up\",\"next\":8,\"reason\":\"gap\"}\n"[..],
        )
        .await
        .unwrap();
        assert_eq!(
            current,
            Some(FromHolder::CatchUp {
                next: 8,
                reason: "gap".into(),
                session_id: None
            })
        );
    }

    /// A mutation's `once` and `subject`, an op record's, and a plugin request's `resent`
    /// keep their wire names, and a sender or record from before them reads as unmarked:
    /// keyed, with no subject, sent once.
    #[test]
    fn op_marks_and_resent_keep_their_wire_names() {
        let marked: ToHolder = serde_json::from_value(serde_json::json!({
            "type": "mutate", "id": 1, "generation": 2, "op_id": "op", "fingerprint": "f",
            "method": "LINE", "path": "", "once": true, "subject": "msg_1"
        }))
        .unwrap();
        let ToHolder::Mutate { once, subject, .. } = &marked else {
            panic!("{marked:?}");
        };
        assert_eq!((*once, subject.as_deref()), (true, Some("msg_1")));
        let wire = serde_json::to_value(&marked).unwrap();
        assert_eq!(
            (&wire["once"], &wire["subject"]),
            (&serde_json::json!(true), &serde_json::json!("msg_1"))
        );

        let unmarked: ToHolder = serde_json::from_value(serde_json::json!({
            "type": "mutate", "id": 1, "generation": 2, "op_id": "op", "fingerprint": "f",
            "method": "LINE", "path": ""
        }))
        .unwrap();
        let ToHolder::Mutate { once, subject, .. } = &unmarked else {
            panic!("{unmarked:?}");
        };
        assert_eq!((*once, subject.as_deref()), (false, None));
        let wire = serde_json::to_value(&unmarked).unwrap();
        assert!(
            wire.get("once").is_none() && wire.get("subject").is_none(),
            "{wire}"
        );

        let old: OpRecord = serde_json::from_value(serde_json::json!({
            "op_id": "op", "fingerprint": "f", "state": "unknown"
        }))
        .unwrap();
        assert_eq!((old.once, old.subject.as_deref()), (false, None));
        let record = serde_json::to_value(OpRecord {
            once: true,
            subject: Some("msg_2".into()),
            ..old
        })
        .unwrap();
        assert_eq!(
            record,
            serde_json::json!({"op_id": "op", "fingerprint": "f", "conflict": null,
                "state": "unknown", "result": null, "once": true, "subject": "msg_2"})
        );

        let request = |resent| FromHolder::PluginRequest {
            id: 3,
            generation: 4,
            method: "POST".into(),
            path: "/plugin/execute".into(),
            headers: Vec::new(),
            body: String::new(),
            resent,
        };
        assert_eq!(serde_json::to_value(request(true)).unwrap()["resent"], true);
        let first = serde_json::to_value(request(false)).unwrap();
        assert!(first.get("resent").is_none(), "{first}");
        assert_eq!(
            serde_json::from_value::<FromHolder>(first).unwrap(),
            request(false)
        );
    }
}
