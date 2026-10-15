//! Transfer the harness ledger's receipt and steer snapshots through Engram's
//! `session-door` byte-storage service. Entorhinal, the move orchestrator, publishes
//! the sealed move point and hands off containers; this adapter only transfers bytes.
use cortexkit_role_agent_data::{errors::*, refs::*};
use serde::Deserialize;
use serde_json::{json, Value};
use thalamus_harness::agent_data::{digest, CutItem, Door, FORMAT, STREAM};

mod live;
pub use live::LiveClient;

// Engram's fixed 1 MiB per-call cap keeps hex-encoded JSON payloads under the
// daemon's 4 MiB module-to-client frame limit.
pub const PAYLOAD_CAP: usize = 1_048_576;

#[derive(Debug)]
pub struct DoorError {
    pub code: String,
}
impl DoorError {
    fn participant(self) -> ErrorBody {
        let code = match self.code.as_str() {
            "caller_forbidden" => RefusalCode::CallerForbidden,
            "not_found" => RefusalCode::CutNotReady,
            "verify_failed" | "decrypt_failed" => RefusalCode::DigestMismatch,
            _ => RefusalCode::Unavailable,
        };
        ErrorBody::new(code, format!("session door refused: {}", self.code))
    }
}

/// Called inside `wire::serve_with_door`'s `spawn_blocking` task. The live client
/// waits for asynchronous RPCs, so these methods must not run on a Tokio executor thread.
pub trait Client: Send + Sync {
    fn call(&self, method: &str, params: Value) -> Result<Value, DoorError>;
}

pub struct EngramDoor<C> {
    client: C,
}
impl<C: Client> EngramDoor<C> {
    pub fn new(client: C) -> Self {
        Self { client }
    }
    fn call<T: serde::de::DeserializeOwned>(
        &self,
        method: &str,
        params: Value,
    ) -> Result<T, ErrorBody> {
        serde_json::from_value(
            self.client
                .call(method, params)
                .map_err(DoorError::participant)?,
        )
        .map_err(|_| unavailable("invalid session-door reply"))
    }
    fn range(&self, session_ref: &str, cut: Option<&CutId>) -> Result<Range, ErrorBody> {
        let mut bytes = Vec::new();
        let mut sealed = None;
        let mut stream_end = None;
        loop {
            let from = bytes.len() as u64;
            let mut params =
                json!({"sessionRef":session_ref,"fromOffset":from,"limit":PAYLOAD_CAP});
            if let Some(cut) = cut {
                params["cutId"] = json!(cut.as_str());
            }
            let reply: ReadReply = self.call("session.read", params)?;
            let page = unhex(&reply.bytes)?;
            if reply.from_offset != from
                || reply.end_offset.checked_sub(from) != Some(page.len() as u64)
                || reply.end_offset > reply.stream_end
                || page.len() > PAYLOAD_CAP
                || stream_end.is_some_and(|end| end != reply.stream_end)
                || (page.is_empty() && from != reply.stream_end)
            {
                return Err(unavailable(
                    "session-door range changed or made no progress",
                ));
            }
            stream_end = Some(reply.stream_end);
            if cut.is_some() {
                let hash = reply.digest.ok_or_else(|| mismatch("cut digest missing"))?;
                if !is_digest(&hash) || sealed.as_ref().is_some_and(|prior| prior != &hash) {
                    return Err(mismatch("cut digest changed"));
                }
                sealed = Some(hash);
            }
            bytes.extend(page);
            if reply.end_offset == reply.stream_end {
                break;
            }
        }
        if sealed.as_ref().is_some_and(|hash| hash != &digest(&bytes)) {
            return Err(mismatch("cut bytes differ from the sealed digest"));
        }
        Ok(Range { bytes, sealed })
    }
    fn covered(&self, session_ref: &str, end: u64) -> Result<(), ErrorBody> {
        let reply: Offsets = self.call("session.cover", json!({"sessionRef":session_ref}))?;
        if reply.durable_offset != end
            || reply.cloud_offset < end
            || reply.cloud_offset > reply.durable_offset
        {
            return Err(unavailable(
                "session door has not cloud-covered the exact prefix",
            ));
        }
        Ok(())
    }
}

impl<C: Client> Door for EngramDoor<C> {
    fn cover(&self, session_ref: &str, stream: &str, bytes: &[u8]) -> Result<(), ErrorBody> {
        identity(session_ref, stream)?;
        // A first snapshot has no previously admitted bytes to verify.
        if bytes.is_empty() {
            return Ok(());
        }
        let prior = self.range(session_ref, None)?;
        if prior.bytes != bytes {
            return Err(mismatch("door does not hold the recorded baseline"));
        }
        self.covered(session_ref, bytes.len() as u64)
    }
    fn admit(&self, item: &CutItem) -> Result<(), ErrorBody> {
        identity(&item.session_ref, &item.stream)?;
        if item.end_offset != item.bytes.len() as u64 || item.digest != digest(&item.bytes) {
            return Err(mismatch("prepared bytes differ from their digest"));
        }
        // After a lost admit reply, read back the durable prefix instead of replaying an
        // append at a stale offset. A conflicting or advanced stream is never overwritten.
        let prior = match self.range(&item.session_ref, None) {
            Ok(range) => range.bytes,
            Err(error) if error.code == RefusalCode::CutNotReady => Vec::new(),
            Err(error) => return Err(error),
        };
        if !item.bytes.starts_with(&prior) {
            return Err(mismatch("door prefix conflicts with the prepared export"));
        }
        let mut from = prior.len() as u64;
        for chunk in item.bytes[prior.len()..].chunks(PAYLOAD_CAP) {
            let reply: Offsets = self.call(
                "session.admit",
                json!({
                    "sessionRef":item.session_ref,"fromOffset":from,"bytes":hex(chunk)
                }),
            )?;
            from += chunk.len() as u64;
            if reply.durable_offset != from || reply.cloud_offset > from {
                return Err(unavailable(
                    "session door acknowledged a different append offset",
                ));
            }
        }
        // Do not record the exported step until Engram confirms remote coverage: a
        // receiver needs every byte even if this machine sleeps immediately afterwards.
        self.covered(&item.session_ref, item.end_offset)
    }
    fn read(&self, cut_id: &CutId, refs: &Refs) -> Result<Vec<CutItem>, ErrorBody> {
        refs.iter()
            .map(|reference| {
                identity(&reference.r#ref, STREAM)?;
                let range = self.range(&reference.r#ref, Some(cut_id))?;
                Ok(CutItem {
                    reference: reference.clone(),
                    session_ref: reference.r#ref.clone(),
                    stream: STREAM.into(),
                    format: FORMAT.into(),
                    end_offset: range.bytes.len() as u64,
                    digest: range.sealed.expect("cut read requires a sealed digest"),
                    bytes: range.bytes,
                })
            })
            .collect()
    }
}

struct Range {
    bytes: Vec<u8>,
    sealed: Option<String>,
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ReadReply {
    bytes: String,
    from_offset: u64,
    end_offset: u64,
    stream_end: u64,
    digest: Option<String>,
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Offsets {
    durable_offset: u64,
    cloud_offset: u64,
}
fn identity(session_ref: &str, stream: &str) -> Result<(), ErrorBody> {
    if stream != STREAM || session_ref.len() != 32 || !session_ref.bytes().all(is_hex) {
        return Err(ErrorBody::new(
            RefusalCode::InvalidRequest,
            "invalid participant stream or container",
        ));
    }
    Ok(())
}
fn unavailable(message: &str) -> ErrorBody {
    ErrorBody::new(RefusalCode::Unavailable, message)
}
fn mismatch(message: &str) -> ErrorBody {
    ErrorBody::new(RefusalCode::DigestMismatch, message)
}
fn is_hex(b: u8) -> bool {
    b.is_ascii_digit() || (b'a'..=b'f').contains(&b)
}
fn is_digest(hash: &str) -> bool {
    hash.len() == 64 && hash.bytes().all(is_hex)
}
fn hex(bytes: &[u8]) -> String {
    const DIGITS: &[u8] = b"0123456789abcdef";
    bytes
        .iter()
        .flat_map(|b| {
            [
                DIGITS[(b >> 4) as usize] as char,
                DIGITS[(b & 15) as usize] as char,
            ]
        })
        .collect()
}
fn unhex(value: &str) -> Result<Vec<u8>, ErrorBody> {
    if !value.len().is_multiple_of(2) || !value.bytes().all(is_hex) {
        return Err(unavailable("invalid session-door hex bytes"));
    }
    let nibble = |b: u8| {
        if b.is_ascii_digit() {
            b - b'0'
        } else {
            b - b'a' + 10
        }
    };
    Ok(value
        .as_bytes()
        .as_chunks::<2>()
        .0
        .iter()
        .map(|pair| (nibble(pair[0]) << 4) | nibble(pair[1]))
        .collect())
}

#[cfg(test)]
pub(crate) mod tests;
