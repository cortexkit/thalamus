//! Transfer the harness ledger's receipt and steer snapshots through Engram's
//! `session-door` byte-storage service. Entorhinal, the move orchestrator, publishes
//! the sealed move point and hands off containers; this adapter only transfers bytes.
use cortexkit_role_agent_data::{errors::*, refs::*};
use serde::Deserialize;
use serde_json::{json, Value};
use std::io::Write;
pub use thalamus_harness::agent_data::CutRange;
use thalamus_harness::agent_data::{
    digest, CutItem, CutSource, DigestWriter, Door, MemorySource, FORMAT, STREAM,
};

mod live;
#[cfg(test)]
pub(crate) use live::call_failure as live_call_failure;
pub use live::{LiveClient, SubcTransport, Transport};

// Engram's fixed 1 MiB per-call cap keeps hex-encoded JSON payloads under the
// daemon's 4 MiB module-to-client frame limit.
pub const PAYLOAD_CAP: usize = 1_048_576;

#[derive(Debug)]
pub struct DoorError {
    /// Decides what the caller does next: a stop code pauses the head, anything
    /// else is retried on a later pass. Transport and reply failures all carry
    /// `unavailable` here, whatever their cause.
    pub code: String,
    pub expected_offset: Option<u64>,
    /// Why the call failed, when the live client observed it. Reporting only:
    /// it never changes whether a head stops or retries.
    pub cause: Option<Box<DoorCause>>,
}

/// Why one session-door call failed, kept so a refused upload can be diagnosed
/// from this module's own log. It never holds request or reply payload bytes.
#[derive(Clone, Debug, PartialEq)]
pub struct DoorCause {
    pub kind: CauseKind,
    /// The most specific code known: the daemon's route-open refusal code, the
    /// module's error code, the reply's `error.code`, or otherwise this client's
    /// own `door_*` code for the failing stage.
    pub code: String,
    /// The daemon's refusal code when it refused to open the route to Engram.
    pub route_open_code: Option<String>,
    /// Why a sent call saw no reply (for example `Deadline`), when the client
    /// library recorded it.
    pub outcome: Option<String>,
    /// `message` of a module error frame, a reply's `error` member or a
    /// route-open refusal, at most 512 characters.
    pub message: Option<String>,
    /// `detail` of the same error, as sent.
    pub detail: Option<Value>,
    /// The failure's display text, at most 512 characters.
    pub text: String,
    /// Time from the start of the call, including any connect, to the failure.
    pub elapsed_ms: u64,
}

/// The stage at which a session-door call failed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CauseKind {
    /// The module has no launch nonce, so it refuses to call unattested.
    Unattested,
    /// Connecting to the subc daemon failed.
    ConnectFailed,
    /// The request never left: route open was refused or failed before send.
    NotSent,
    /// The request was sent but no terminal reply arrived (including timeout).
    OutcomeUnknown,
    /// Engram answered with an error frame.
    ModuleError,
    StaleRouteHandle,
    SubscriptionBackpressure,
    /// The client library could not resolve the target capability.
    CapabilityResolution,
    /// The reply was not JSON.
    ReplyUnparseable,
    /// The reply was JSON with neither a `result` nor a usable `error` member.
    ReplyUnrecognized,
    /// The reply carried an `error` member instead of `result`.
    ReplyError,
}
impl CauseKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Unattested => "unattested",
            Self::ConnectFailed => "connect_failed",
            Self::NotSent => "not_sent",
            Self::OutcomeUnknown => "outcome_unknown",
            Self::ModuleError => "module_error",
            Self::StaleRouteHandle => "stale_route_handle",
            Self::SubscriptionBackpressure => "subscription_backpressure",
            Self::CapabilityResolution => "capability_resolution",
            Self::ReplyUnparseable => "reply_unparseable",
            Self::ReplyUnrecognized => "reply_unrecognized",
            Self::ReplyError => "reply_error",
        }
    }
}

impl DoorError {
    fn participant(self) -> ErrorBody {
        let stop = match self.code.as_str() {
            "offset_mismatch" => Some("head_backup_stream_diverged"),
            "taken_over" => Some("head_backup_taken_over"),
            code if code.contains("lease") => Some("head_backup_lease_refused"),
            _ => None,
        };
        if let Some(code) = stop {
            return unavailable(code);
        }
        let code = match self.code.as_str() {
            "caller_forbidden" => RefusalCode::CallerForbidden,
            "not_found" => RefusalCode::CutNotReady,
            "verify_failed" | "decrypt_failed" => RefusalCode::DigestMismatch,
            _ => RefusalCode::Unavailable,
        };
        // Name the observed cause, not just `unavailable`, so the head-backup
        // notice says why. Stop decisions above read only `self.code`.
        let reported = self
            .cause
            .as_ref()
            .map_or(self.code.as_str(), |cause| cause.code.as_str());
        ErrorBody::new(code, format!("session door refused: {reported}"))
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
    /// Stream a sealed cut into a staging sink. Consume the sink only on success:
    /// it can contain unverified bytes when an RPC, write, or digest check fails.
    /// Transfer memory is O(PAYLOAD_CAP), independent of the cut length, provided
    /// the sink itself is bounded (for example a file, not a growing Vec).
    pub fn read_to(
        &self,
        session_ref: &str,
        cut: &CutId,
        sink: &mut dyn Write,
    ) -> Result<CutRange, ErrorBody> {
        identity(session_ref, STREAM)?;
        self.range_to(session_ref, Some(cut), sink)
    }
    fn range_to(
        &self,
        session_ref: &str,
        cut: Option<&CutId>,
        sink: &mut dyn Write,
    ) -> Result<CutRange, ErrorBody> {
        let mut writer = DigestWriter::new(sink);
        let mut from = 0;
        let mut sealed = None;
        let mut stream_end = None;
        loop {
            let mut params =
                json!({"sessionRef":session_ref,"fromOffset":from,"limit":PAYLOAD_CAP});
            if let Some(cut) = cut {
                params["cutId"] = json!(cut.as_str());
            }
            let reply: ReadReply = self.call("session.read", params)?;
            if reply.bytes.len() > 2 * PAYLOAD_CAP {
                return Err(unavailable("session-door page exceeds payload cap"));
            }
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
            writer
                .write_all(&page)
                .map_err(|_| unavailable("cut sink write failed"))?;
            from = reply.end_offset;
            if reply.end_offset == reply.stream_end {
                break;
            }
        }
        let (_, digest) = writer.finish();
        if sealed.as_ref().is_some_and(|hash| hash != &digest) {
            return Err(mismatch("cut bytes differ from the sealed digest"));
        }
        Ok(CutRange {
            end_offset: from,
            digest,
        })
    }
    /// Read the session's durable and cloud offsets through `session.cover`.
    /// Cover is Engram's flush-and-wait call: it uploads every record admitted
    /// so far before replying, so it can take minutes and the live client gives
    /// it a longer deadline than other methods. Its reply carries only
    /// `durableOffset` and `cloudOffset`; today's Engram never sends a digest,
    /// so `durable_digest` is always `None` here.
    fn offsets(&self, session_ref: &str) -> Result<Offsets, ErrorBody> {
        let reply: Offsets = self.call("session.cover", json!({"sessionRef":session_ref}))?;
        if reply.cloud_offset > reply.durable_offset {
            return Err(unavailable("cloud offset exceeds durable offset"));
        }
        Ok(reply)
    }
    fn covered(&self, session_ref: &str, end: u64) -> Result<(), ErrorBody> {
        let reply = self.offsets(session_ref)?;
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

    /// Verify a recorded baseline, not a retry checkpoint. This is the only
    /// explicit baseline operation that rereads remote bytes: a durable length
    /// alone cannot prove the baseline's identity. Lost-reply recovery in
    /// `checked_offset` also rereads the remote prefix whenever the door sends
    /// no durable digest, which against today's Engram is every time.
    /// The bytes are hashed page by page into a discard sink.
    pub fn cover_source(
        &self,
        session_ref: &str,
        stream: &str,
        source: &dyn CutSource,
    ) -> Result<(), ErrorBody> {
        identity(session_ref, stream)?;
        if source.is_empty() {
            return Ok(());
        }
        let prior = self.range_to(session_ref, None, &mut std::io::sink())?;
        if prior.end_offset != source.len() || prior.digest != source.digest() {
            return Err(mismatch("door does not hold the recorded baseline"));
        }
        self.covered(session_ref, source.len())
    }

    fn checked_offset(&self, session_ref: &str, source: &dyn CutSource) -> Result<u64, ErrorBody> {
        let offsets = match self.offsets(session_ref) {
            Ok(offsets) => offsets,
            Err(error) if error.code == RefusalCode::CutNotReady => Offsets {
                durable_offset: 0,
                cloud_offset: 0,
                durable_digest: None,
            },
            Err(error) => return Err(error),
        };
        let from = offsets.durable_offset;
        let Some(prefix) = source
            .durable_prefix()
            .map_err(|_| unavailable("producer checkpoint unavailable"))?
        else {
            return Ok(from);
        };
        let diverged = || unavailable("head_backup_stream_diverged");
        if from < prefix.end_offset || from > source.len() {
            return Err(diverged());
        }
        if from == prefix.end_offset {
            // A door that reports a digest lets this catch a same-length
            // divergence; today's cover never does, so this check is skipped
            // and the recorded prefix is trusted by length alone.
            if offsets
                .durable_digest
                .as_ref()
                .is_some_and(|digest| digest != &prefix.digest)
            {
                return Err(diverged());
            }
            return Ok(from);
        }
        // Only a persisted admission intent can explain an unacknowledged advance.
        // Its local immutable bytes still need verification against Engram's prefix.
        if source
            .inflight_end()
            .map_err(|_| diverged())?
            .is_none_or(|end| from > end)
        {
            return Err(diverged());
        }
        let digest = source.digest_at(from).map_err(|_| diverged())?;
        // Today's cover reply has no digest, so recovery always takes the
        // second branch and reads Engram's whole stream back to compare it.
        if let Some(remote) = offsets.durable_digest {
            if remote != digest {
                return Err(diverged());
            }
        } else {
            let remote = self.range_to(session_ref, None, &mut std::io::sink())?;
            if remote.end_offset != from || remote.digest != digest {
                return Err(diverged());
            }
        }
        tracing::info!(target: "head_backup", reason = "head_backup_verified_inflight_recovery", session_ref, end = from, "verified a lost admission reply before confirming its prefix");
        Ok(from)
    }

    /// Append only the not-yet-durable suffix of an immutable producer cut.
    /// Normal retries require the recorded durable end and optional digest.
    /// Only a journaled in-flight admission may recover an advance, after
    /// verifying its exact prefix rather than trusting an offset alone.
    /// Peak adapter storage is one raw cap-sized buffer plus its 2*cap hex
    /// string and bounded RPC serialization copies, O(cap), not O(source.len()).
    pub fn admit_source(
        &self,
        session_ref: &str,
        stream: &str,
        source: &dyn CutSource,
    ) -> Result<(), ErrorBody> {
        identity(session_ref, stream)?;
        if !is_digest(source.digest()) {
            return Err(mismatch("invalid prepared digest"));
        }
        let mut from = self.checked_offset(session_ref, source)?;
        if from > source.len() {
            return Err(mismatch("door is ahead of the prepared export"));
        }
        source
            .confirmed(from)
            .map_err(|_| unavailable("producer durability checkpoint failed"))?;
        let mut buffer = vec![0; PAYLOAD_CAP];
        while from < source.len() {
            let count = (source.len() - from).min(PAYLOAD_CAP as u64) as usize;
            let mut filled = 0;
            while filled < count {
                let n = source
                    .read_at(from + filled as u64, &mut buffer[filled..count])
                    .map_err(|_| unavailable("cut source read failed"))?;
                if n == 0 || n > count - filled {
                    return Err(unavailable("cut source made no progress"));
                }
                filled += n;
            }
            let next = from + count as u64;
            source
                .admitting(from, next)
                .map_err(|_| unavailable("producer admission journal failed"))?;
            let reply = self.client.call(
                "session.admit",
                json!({"sessionRef":session_ref,"fromOffset":from,"bytes":hex(&buffer[..count])}),
            );
            let reply: Offsets = match reply {
                Ok(value) => serde_json::from_value(value)
                    .map_err(|_| unavailable("invalid session-door reply"))?,
                Err(error) if error.code == "offset_mismatch" => {
                    if source
                        .durable_prefix()
                        .map_err(|_| unavailable("producer checkpoint unavailable"))?
                        .is_some()
                    {
                        return Err(error.participant());
                    }
                    let expected = match error.expected_offset {
                        Some(offset) => offset,
                        None => self.offsets(session_ref)?.durable_offset,
                    };
                    if expected <= from || expected > source.len() {
                        return Err(mismatch("door offset conflicts with the prepared export"));
                    }
                    from = expected;
                    source
                        .confirmed(from)
                        .map_err(|_| unavailable("producer durability checkpoint failed"))?;
                    continue;
                }
                Err(error) => return Err(error.participant()),
            };
            if reply.durable_offset != next || reply.cloud_offset > next {
                if source
                    .durable_prefix()
                    .map_err(|_| unavailable("producer checkpoint unavailable"))?
                    .is_some()
                {
                    return Err(unavailable("head_backup_stream_diverged"));
                }
                return Err(unavailable(
                    "session door acknowledged a different append offset",
                ));
            }
            if let Some(digest) = reply.durable_digest {
                if source
                    .durable_prefix()
                    .map_err(|_| unavailable("producer checkpoint unavailable"))?
                    .is_some()
                    && source
                        .digest_at(next)
                        .map_err(|_| unavailable("producer prefix digest unavailable"))?
                        != digest
                {
                    return Err(unavailable("head_backup_stream_diverged"));
                }
            }
            from = next;
            source
                .confirmed(from)
                .map_err(|_| unavailable("producer durability checkpoint failed"))?;
        }
        // Do not record the exported step until Engram confirms remote coverage: a
        // receiver needs every byte even if this machine sleeps immediately afterwards.
        self.covered(session_ref, from)
    }
}

impl<C: Client> Door for EngramDoor<C> {
    fn validate_source(
        &self,
        session_ref: &str,
        stream: &str,
        source: &dyn CutSource,
    ) -> Result<(), ErrorBody> {
        identity(session_ref, stream)?;
        let from = self.checked_offset(session_ref, source)?;
        source
            .confirmed(from)
            .map_err(|_| unavailable("producer durability checkpoint failed"))
    }
    fn current_len(&self, session_ref: &str) -> Result<u64, ErrorBody> {
        identity(session_ref, STREAM)?;
        Ok(self.offsets(session_ref)?.durable_offset)
    }
    fn read_current_to(
        &self,
        session_ref: &str,
        sink: &mut dyn Write,
    ) -> Result<CutRange, ErrorBody> {
        identity(session_ref, STREAM)?;
        self.range_to(session_ref, None, sink)
    }
    fn cover_source(
        &self,
        session_ref: &str,
        stream: &str,
        source: &dyn CutSource,
    ) -> Result<(), ErrorBody> {
        EngramDoor::cover_source(self, session_ref, stream, source)
    }
    fn admit_source(
        &self,
        session_ref: &str,
        stream: &str,
        source: &dyn CutSource,
    ) -> Result<(), ErrorBody> {
        EngramDoor::admit_source(self, session_ref, stream, source)
    }
    fn read_to(
        &self,
        session_ref: &str,
        cut: &CutId,
        sink: &mut dyn Write,
    ) -> Result<CutRange, ErrorBody> {
        EngramDoor::read_to(self, session_ref, cut, sink)
    }
    fn cover(&self, session_ref: &str, stream: &str, bytes: &[u8]) -> Result<(), ErrorBody> {
        self.cover_source(
            session_ref,
            stream,
            &MemorySource::new(bytes, &digest(bytes)),
        )
    }
    fn admit(&self, item: &CutItem) -> Result<(), ErrorBody> {
        identity(&item.session_ref, &item.stream)?;
        if item.end_offset != item.bytes.len() as u64 {
            return Err(mismatch("prepared bytes differ from their digest"));
        }
        self.admit_source(
            &item.session_ref,
            &item.stream,
            &MemorySource::new(&item.bytes, &item.digest),
        )
    }
    fn read(&self, cut_id: &CutId, refs: &Refs) -> Result<Vec<CutItem>, ErrorBody> {
        refs.iter()
            .map(|reference| {
                identity(&reference.r#ref, STREAM)?;
                // Ledger snapshots retain their small in-memory representation. Large
                // session producers use read_to with a file sink instead of this shim.
                let mut bytes = Vec::new();
                let range = self.read_to(&reference.r#ref, cut_id, &mut bytes)?;
                Ok(CutItem {
                    reference: reference.clone(),
                    session_ref: reference.r#ref.clone(),
                    stream: STREAM.into(),
                    format: FORMAT.into(),
                    end_offset: range.end_offset,
                    digest: range.digest,
                    bytes,
                })
            })
            .collect()
    }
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
    /// Digest of the durable prefix, when the door reports one. `session.cover`
    /// in today's Engram replies with the two offsets only, so a cover reply
    /// always leaves this `None`.
    #[serde(default, alias = "digest")]
    durable_digest: Option<String>,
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
