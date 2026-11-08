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
//!   and answers `welcome` with any exit it is still holding for the next instance. The
//!   connection then stays open as the attachment, and the holder sends the attached
//!   instance its `exit` notice when the host ends.
//! - `stop`, fenced: honoured only at the generation attached now; an earlier one is refused
//!   `stale_generation`. A module that has not said `hello` at that generation is refused
//!   `not_attached`.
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
    },
    Described {
        protocol: String,
        record: Box<HolderRecord>,
        host_alive: bool,
        #[serde(default)]
        exit: Option<ExitNotice>,
    },
    Welcome {
        protocol: String,
        generation: u64,
        record: Box<HolderRecord>,
        /// The exit the holder kept while no instance was attached, which this instance
        /// now receives; the holder exits once it has delivered it.
        #[serde(default)]
        exit: Option<ExitNotice>,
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

/// What a module instance sends.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ToHolder {
    Describe {
        protocol: String,
        proof: String,
    },
    Hello {
        protocol: String,
        proof: String,
        instance: String,
        generation: u64,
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
}

impl ToHolder {
    /// The protocol and proof a connection's first message must carry.
    pub fn credentials(&self) -> Option<(&str, &str)> {
        match self {
            Self::Describe { protocol, proof }
            | Self::Hello {
                protocol, proof, ..
            } => Some((protocol, proof)),
            Self::Stop {
                protocol: Some(protocol),
                proof: Some(proof),
                ..
            } => Some((protocol, proof)),
            Self::Stop { .. } => None,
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
    let mut line = Vec::new();
    let read = (&mut *reader)
        .take(MAX_LINE as u64 + 1)
        .read_until(b'\n', &mut line)
        .await?;
    if read == 0 {
        return Ok(None);
    }
    if line.len() > MAX_LINE {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "control line too long",
        ));
    }
    serde_json::from_slice(&line)
        .map(Some)
        .map_err(|error| std::io::Error::new(std::io::ErrorKind::InvalidData, error))
}

#[cfg(test)]
mod tests {
    use super::*;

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
}
