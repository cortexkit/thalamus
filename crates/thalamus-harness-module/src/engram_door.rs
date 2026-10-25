//! Transfer the harness ledger's receipt and steer snapshots through Engram's
//! `session-door` byte-storage service. Entorhinal, the move orchestrator, publishes
//! the sealed move point and hands off containers; this adapter only transfers bytes.
use cortexkit_role_agent_data::{errors::*, refs::*};
use serde::Deserialize;
use serde_json::{json, Value};
use std::io::Write;
pub use thalamus_harness::agent_data::CutRange;
use thalamus_harness::agent_data::{
    digest, CutItem, CutSource, Door, MemorySource, FORMAT, STREAM,
};

mod live;
#[cfg(test)]
pub(crate) use live::call_failure as live_call_failure;
pub use live::{LiveClient, SubcTransport, Transport};

// Engram's fixed 1 MiB per-call cap keeps hex-encoded JSON payloads under the
// daemon's 4 MiB module-to-client frame limit.
pub const PAYLOAD_CAP: usize = 1_048_576;

/// A zero-length checkpoint probe reached a door that has no checkpoint method.
pub(crate) const CHECKPOINT_NOT_SERVED: &str = "session_checkpoint_not_served";

fn checkpoint_not_served(error: &DoorError) -> bool {
    raw_code(error) == "invalid_request"
        && error
            .cause
            .as_deref()
            .and_then(|cause| cause.detail.as_ref())
            .is_some_and(|detail| {
                detail["method"] == "session.checkpoint" && detail["service"] == "session-door"
            })
}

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
        let stop = stop_for_code(&self.code);
        if let Some(code) = stop {
            return unavailable(&format!(
                "{code}: session door code={}; cause={:?}",
                self.code, self.cause
            ));
        }
        let code = match self.code.as_str() {
            "caller_forbidden" => RefusalCode::CallerForbidden,
            "not_found" => RefusalCode::CutNotReady,
            "verify_failed" | "decrypt_failed" => RefusalCode::DigestMismatch,
            _ => RefusalCode::Unavailable,
        };
        // Keep the most specific observed code and the complete diagnostic
        // cause so a retry or pause remains explainable after a restart.
        let reported = self
            .cause
            .as_ref()
            .map_or(self.code.as_str(), |cause| cause.code.as_str());
        ErrorBody::new(
            code,
            format!(
                "session door refused: {reported}; code={reported}; cause={:?}",
                self.cause
            ),
        )
    }
}

fn stop_for_code(code: &str) -> Option<&'static str> {
    match code {
        "offset_mismatch" => Some("head_backup_stream_diverged"),
        "taken_over" => Some("head_backup_taken_over"),
        "lease_held_elsewhere"
        | "container_handed_off"
        | "cut_pending_handoff"
        | "takeover_verification_failed"
        | "lease_not_writable" => Some("head_backup_lease_refused"),
        _ => None,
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
        let range = self.range(session_ref, cut, sink)?;
        // These callers hash or store the stream from byte zero. Bytes below a
        // trimmed floor never reached the sink, so a floor read is refused by
        // name instead of being passed off as the whole stream.
        if range.floor > 0 {
            return Err(unavailable(&format!(
                "{STREAM_TRIMMED}: the stream starts at its committed floor {}",
                range.floor
            )));
        }
        Ok(CutRange {
            end_offset: range.end_offset,
            digest: range.digest,
        })
    }
    /// Read a stream page by page into `sink`, starting at byte zero or, when
    /// Engram has trimmed the stream, at the committed floor its `below_floor`
    /// refusal names. The digest is always SHA-256 over the whole stream
    /// [0, end): a read from a floor starts its hash from the midstate a
    /// cut-bound reply carries. A read with no way to check that digest from
    /// what it holds is refused by `floor_start`, never let through unchecked.
    fn range(
        &self,
        session_ref: &str,
        cut: Option<&CutId>,
        sink: &mut dyn Write,
    ) -> Result<Range, ErrorBody> {
        let mut from = 0;
        let mut floor = 0;
        let mut state: Option<crate::stream_digest::State> = None;
        let mut sealed = None;
        let mut stream_end = None;
        loop {
            let mut params =
                json!({"sessionRef":session_ref,"fromOffset":from,"limit":PAYLOAD_CAP});
            if let Some(cut) = cut {
                params["cutId"] = json!(cut.as_str());
            }
            let reply = match self.client.call("session.read", params) {
                Ok(value) => serde_json::from_value::<ReadReply>(value)
                    .map_err(|_| unavailable("invalid session-door reply"))?,
                Err(error) if state.is_none() && raw_code(&error) == "below_floor" => {
                    let committed = below_floor(&error)?;
                    if committed <= from {
                        return Err(unavailable(
                            "session door refused below_floor without a higher floor",
                        ));
                    }
                    from = committed;
                    floor = committed;
                    continue;
                }
                Err(error) => return Err(error.participant()),
            };
            if state.is_none() {
                state = Some(floor_start(floor, cut.is_some(), &reply)?);
            }
            let state = state.as_mut().expect("hash state set above");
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
            sink.write_all(&page)
                .map_err(|_| unavailable("cut sink write failed"))?;
            state.update(&page);
            from = reply.end_offset;
            if reply.end_offset == reply.stream_end {
                break;
            }
        }
        let state = state.expect("at least one page was read");
        let digest = state.hex();
        if sealed.as_ref().is_some_and(|hash| hash != &digest) {
            return Err(mismatch("cut bytes differ from the sealed digest"));
        }
        Ok(Range {
            floor,
            end_offset: from,
            digest,
            state,
        })
    }
    /// Declare bytes [start, end) of this session's stream a complete
    /// checkpoint with `session.checkpoint`. Engram keeps the larger end when
    /// the same start is declared again, so a reply with a different start or
    /// a smaller end is not the checkpoint asked for.
    pub fn checkpoint(
        &self,
        session_ref: &str,
        start: u64,
        end: u64,
    ) -> Result<(u64, u64), ErrorBody> {
        identity(session_ref, STREAM)?;
        let reply = self
            .client
            .call(
                "session.checkpoint",
                json!({"sessionRef":session_ref,"start":start,"end":end}),
            )
            .map_err(|error| {
                if start == 0 && end == 0 && checkpoint_not_served(&error) {
                    unavailable(CHECKPOINT_NOT_SERVED)
                } else {
                    retention_error(error)
                }
            })?;
        let reply: CheckpointReply =
            serde_json::from_value(reply).map_err(|_| unavailable("invalid session-door reply"))?;
        if reply.start != start || reply.end < end {
            return Err(unavailable("session door recorded a different checkpoint"));
        }
        Ok((reply.start, reply.end))
    }
    /// Ask Engram to drop the stream below `floor` with `session.trim`. The
    /// floor takes effect at a later fold, so the committed floor in the reply
    /// can lag the requested one.
    pub fn trim(&self, session_ref: &str, floor: u64) -> Result<(u64, u64), ErrorBody> {
        identity(session_ref, STREAM)?;
        let reply = self
            .client
            .call(
                "session.trim",
                json!({"sessionRef":session_ref,"floor":floor}),
            )
            .map_err(retention_error)?;
        let reply: TrimReply =
            serde_json::from_value(reply).map_err(|_| unavailable("invalid session-door reply"))?;
        if reply.committed_floor > reply.requested_floor.max(floor) {
            return Err(unavailable(
                "session door committed a floor nobody requested",
            ));
        }
        Ok((reply.requested_floor, reply.committed_floor))
    }
    /// Engram's digest of this session's stream [0, end) with
    /// `session.digest`, read from its local index without any cloud call. A
    /// refusal keeps Engram's own code (see `recovery_code`), because recovery
    /// decides per code whether to stop, start over or retry.
    pub fn stream_digest(
        &self,
        session_ref: &str,
        end: Option<u64>,
    ) -> Result<thalamus_harness::agent_data::StreamDigest, ErrorBody> {
        identity(session_ref, STREAM)?;
        let mut params = json!({"sessionRef":session_ref});
        if let Some(end) = end {
            params["end"] = json!(end);
        }
        let reply = self
            .client
            .call("session.digest", params)
            .map_err(recovery_error)?;
        let reply: DigestReply =
            serde_json::from_value(reply).map_err(|_| unavailable("invalid session-door reply"))?;
        if !is_digest(&reply.digest)
            || reply.floor > reply.end
            || end.is_some_and(|end| end != reply.end)
        {
            return Err(unavailable("session door digest reply is inconsistent"));
        }
        Ok(thalamus_harness::agent_data::StreamDigest {
            end: reply.end,
            digest: reply.digest,
            floor: reply.floor,
            chaining: reply.midstate.chaining,
            tail: reply.midstate.tail,
        })
    }
    /// One unbound `session.read` page of at most `limit` bytes from `from`.
    /// A refusal keeps Engram's own code, as for `stream_digest`.
    pub fn read_page(
        &self,
        session_ref: &str,
        from: u64,
        limit: u64,
    ) -> Result<thalamus_harness::agent_data::StreamPage, ErrorBody> {
        identity(session_ref, STREAM)?;
        if limit == 0 || limit > PAYLOAD_CAP as u64 {
            return Err(ErrorBody::new(
                RefusalCode::InvalidRequest,
                "session-door read limit outside 1..=1 MiB",
            ));
        }
        let reply = self
            .client
            .call(
                "session.read",
                json!({"sessionRef":session_ref,"fromOffset":from,"limit":limit}),
            )
            .map_err(recovery_error)?;
        let reply: ReadReply =
            serde_json::from_value(reply).map_err(|_| unavailable("invalid session-door reply"))?;
        if reply.bytes.len() > 2 * PAYLOAD_CAP {
            return Err(unavailable("session-door page exceeds payload cap"));
        }
        let bytes = unhex(&reply.bytes)?;
        if reply.from_offset != from
            || reply.end_offset.checked_sub(from) != Some(bytes.len() as u64)
            || bytes.len() as u64 > limit
            || reply.end_offset > reply.stream_end
        {
            return Err(unavailable("session-door page does not match its request"));
        }
        Ok(thalamus_harness::agent_data::StreamPage {
            bytes,
            from_offset: reply.from_offset,
            end_offset: reply.end_offset,
            stream_end: reply.stream_end,
        })
    }
    /// Read where Engram stands on this session's stream with `session.offsets`.
    /// It answers at once, without uploading anything: `durableOffset` is the
    /// end of the stream Engram holds on this machine, so the next admit must
    /// start there, and `cloudOffset` is how far Engram's own background
    /// writer has confirmed uploading it, which can lag by seconds or minutes.
    /// A session Engram has never seen answers zero for both. Its reply has
    /// no digest, so `durable_digest` is always `None` here. Every position
    /// check reads this; only `covered` asks Engram to flush first.
    fn offsets(&self, session_ref: &str) -> Result<Offsets, ErrorBody> {
        checked_offsets(self.call("session.offsets", json!({"sessionRef":session_ref}))?)
    }
    /// Ask Engram to upload everything admitted so far and wait for the cloud
    /// to confirm it (`session.cover`, which can take minutes, so the live
    /// client gives it a longer deadline). Only moves call this: a move must
    /// know the cloud holds the exact prefix before it completes. Background
    /// backup reads `offsets` instead and never waits on an upload. Once the
    /// cloud confirms the prefix, the source may discard its local copy.
    fn covered(
        &self,
        session_ref: &str,
        end: u64,
        source: &dyn CutSource,
    ) -> Result<(), ErrorBody> {
        let reply =
            checked_offsets(self.call("session.cover", json!({"sessionRef":session_ref}))?)?;
        if reply.durable_offset != end || reply.cloud_offset < end {
            return Err(unavailable(
                "session door has not cloud-covered the exact prefix",
            ));
        }
        source
            .cloud_confirmed(end)
            .map_err(|_| unavailable("producer cloud checkpoint failed"))
    }

    /// Verify a recorded baseline, not a retry checkpoint, and wait until the
    /// cloud holds it. Moves call this; background backup calls
    /// `verify_source` alone, which never waits on an upload.
    pub fn cover_source(
        &self,
        session_ref: &str,
        stream: &str,
        source: &dyn CutSource,
    ) -> Result<(), ErrorBody> {
        self.verify_source(session_ref, stream, source)?;
        if source.is_empty() {
            return Ok(());
        }
        self.covered(session_ref, source.len(), source)
    }

    /// Prove Engram's current stream is exactly a recorded baseline.
    ///
    /// A producer that records which prefix Engram acknowledged (head
    /// backup's spool) proves it by its suffix, the same way every admission
    /// does: Engram's end must equal the baseline's, and any part of it this
    /// producer had not seen acknowledged must be bytes it journaled as in
    /// flight, compared byte for byte by `checked_offset`. Nothing below the
    /// acknowledged end is reread, so this works on a stream Engram trimmed
    /// (our acknowledged end is never below the floor: we only trim to bytes
    /// we hold).
    ///
    /// A source with no such record has only its whole-stream digest, so the
    /// whole stream is reread from byte zero and hashed into a discard sink;
    /// above a trimmed floor that read refuses by name.
    pub fn verify_source(
        &self,
        session_ref: &str,
        stream: &str,
        source: &dyn CutSource,
    ) -> Result<(), ErrorBody> {
        identity(session_ref, stream)?;
        if source.is_empty() {
            return Ok(());
        }
        if source
            .durable_prefix()
            .map_err(|_| unavailable("producer checkpoint unavailable"))?
            .is_some()
        {
            if self.checked_offset(session_ref, source)?.durable_offset != source.len() {
                return Err(mismatch("door does not hold the recorded baseline"));
            }
            return Ok(());
        }
        let prior = self.range_to(session_ref, None, &mut std::io::sink())?;
        if prior.end_offset != source.len() || prior.digest != source.digest() {
            return Err(mismatch("door does not hold the recorded baseline"));
        }
        Ok(())
    }

    /// The splice and ownership check every admission and position check
    /// runs first. Engram's `durableOffset` from `session.offsets` must equal
    /// the end this source recorded as acknowledged, or exceed it only by
    /// bytes this source journaled before sending, verified against Engram's
    /// copy byte for byte. Anything else means another writer or a lost
    /// stream, and the check fails with `head_backup_stream_diverged`, which
    /// pauses that head. Returns Engram's reply, whose
    /// durable offset is where the next admit starts.
    fn checked_offset(
        &self,
        session_ref: &str,
        source: &dyn CutSource,
    ) -> Result<Offsets, ErrorBody> {
        // `session.offsets` answers zero for both offsets for a session Engram
        // has never seen; a door that refuses with `not_found` instead means
        // the same thing.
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
            return Ok(offsets);
        };
        let diverged = || unavailable("head_backup_stream_diverged");
        if from < prefix.end_offset || from > source.len() {
            return Err(diverged());
        }
        if from == prefix.end_offset {
            // A door that reports a digest lets this catch a same-length
            // divergence; `session.offsets` never does, so this check is
            // skipped and the recorded prefix is trusted by length alone.
            if offsets
                .durable_digest
                .as_ref()
                .is_some_and(|digest| digest != &prefix.digest)
            {
                return Err(diverged());
            }
            return Ok(offsets);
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
        // The `session.offsets` reply has no digest, so recovery always takes
        // the second branch: it reads back only Engram's bytes beyond the
        // acknowledged end and compares them byte for byte with the journaled
        // bytes this producer still holds. The acknowledged end is never below
        // a trimmed floor, so this read works on a trimmed stream too.
        if let Some(remote) = &offsets.durable_digest {
            if remote != &source.digest_at(from).map_err(|_| diverged())? {
                return Err(diverged());
            }
        } else if !self.suffix_matches(session_ref, prefix.end_offset, from, source)? {
            return Err(diverged());
        }
        tracing::info!(target: "head_backup", reason = "head_backup_verified_inflight_recovery", session_ref, end = from, "verified a lost admission reply before confirming its prefix");
        Ok(offsets)
    }

    /// Whether Engram's stream ends at `to` and its bytes [from, to) equal the
    /// source's, read with unbound reads that start at `from` and compared
    /// page by page. A stream that changes length while it is read, or a page
    /// that makes no progress, does not match.
    fn suffix_matches(
        &self,
        session_ref: &str,
        mut from: u64,
        to: u64,
        source: &dyn CutSource,
    ) -> Result<bool, ErrorBody> {
        let mut local = vec![0; PAYLOAD_CAP];
        while from < to {
            let reply: ReadReply = self.call(
                "session.read",
                json!({"sessionRef":session_ref,"fromOffset":from,"limit":PAYLOAD_CAP}),
            )?;
            if reply.bytes.len() > 2 * PAYLOAD_CAP {
                return Err(unavailable("session-door page exceeds payload cap"));
            }
            let page = unhex(&reply.bytes)?;
            if reply.from_offset != from
                || reply.end_offset.checked_sub(from) != Some(page.len() as u64)
                || page.is_empty()
                || page.len() > PAYLOAD_CAP
                || reply.end_offset > to
                || reply.stream_end != to
            {
                return Ok(false);
            }
            let mut filled = 0;
            while filled < page.len() {
                let n = source
                    .read_at(from + filled as u64, &mut local[filled..page.len()])
                    .map_err(|_| unavailable("cut source read failed"))?;
                if n == 0 {
                    return Err(unavailable("cut source made no progress"));
                }
                filled += n;
            }
            if local[..page.len()] != page[..] {
                return Ok(false);
            }
            from = reply.end_offset;
        }
        Ok(true)
    }

    /// Admit the not-yet-durable suffix, then wait until Engram's cloud holds
    /// the whole source. Moves call this; background backup calls
    /// `append_source`, which never waits on an upload.
    pub fn admit_source(
        &self,
        session_ref: &str,
        stream: &str,
        source: &dyn CutSource,
    ) -> Result<(), ErrorBody> {
        self.append_source(session_ref, stream, source)?;
        // Do not record the exported step until Engram confirms remote coverage: a
        // receiver needs every byte even if this machine sleeps immediately afterwards.
        self.covered(session_ref, source.len(), source)
    }

    /// Append only the not-yet-durable suffix of an immutable producer cut,
    /// returning once Engram durably holds it on this machine.
    /// Normal retries require the recorded durable end and optional digest.
    /// Only a journaled in-flight admission may recover an advance, after
    /// verifying its exact prefix rather than trusting an offset alone.
    /// Peak adapter storage is one raw cap-sized buffer plus its 2*cap hex
    /// string and bounded RPC serialization copies, O(cap), not O(source.len()).
    pub fn append_source(
        &self,
        session_ref: &str,
        stream: &str,
        source: &dyn CutSource,
    ) -> Result<(), ErrorBody> {
        identity(session_ref, stream)?;
        if !is_digest(source.digest()) {
            return Err(mismatch("invalid prepared digest"));
        }
        let mut from = self.checked_offset(session_ref, source)?.durable_offset;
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
        Ok(())
    }
}

impl<C: Client> Door for EngramDoor<C> {
    fn validate_source(
        &self,
        session_ref: &str,
        stream: &str,
        source: &dyn CutSource,
    ) -> Result<u64, ErrorBody> {
        identity(session_ref, stream)?;
        let offsets = self.checked_offset(session_ref, source)?;
        source
            .confirmed(offsets.durable_offset)
            .map_err(|_| unavailable("producer durability checkpoint failed"))?;
        // Free local bytes only as far as Engram's cloud copy reaches, read
        // from the same reply the checks above used.
        source
            .cloud_confirmed(offsets.cloud_offset)
            .map_err(|_| unavailable("producer cloud checkpoint failed"))?;
        Ok(offsets.cloud_offset)
    }
    fn append_source(
        &self,
        session_ref: &str,
        stream: &str,
        source: &dyn CutSource,
    ) -> Result<(), ErrorBody> {
        EngramDoor::append_source(self, session_ref, stream, source)
    }
    fn verify_source(
        &self,
        session_ref: &str,
        stream: &str,
        source: &dyn CutSource,
    ) -> Result<(), ErrorBody> {
        EngramDoor::verify_source(self, session_ref, stream, source)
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
    fn read_cut_from_floor(
        &self,
        session_ref: &str,
        cut: &CutId,
        sink: &mut dyn Write,
    ) -> Result<thalamus_harness::agent_data::FloorRange, ErrorBody> {
        identity(session_ref, STREAM)?;
        let range = self.range(session_ref, Some(cut), sink)?;
        Ok(thalamus_harness::agent_data::FloorRange {
            floor: range.floor,
            end_offset: range.end_offset,
            digest: range.digest,
            hash_state: if range.floor > 0 {
                Some(
                    range
                        .state
                        .save()
                        .map_err(|e| unavailable(&e.to_string()))?,
                )
            } else {
                None
            },
        })
    }
    fn checkpoint(&self, session_ref: &str, start: u64, end: u64) -> Result<(u64, u64), ErrorBody> {
        EngramDoor::checkpoint(self, session_ref, start, end)
    }
    fn trim(&self, session_ref: &str, floor: u64) -> Result<(u64, u64), ErrorBody> {
        EngramDoor::trim(self, session_ref, floor)
    }
    fn stream_digest(
        &self,
        session_ref: &str,
        end: Option<u64>,
    ) -> Result<thalamus_harness::agent_data::StreamDigest, ErrorBody> {
        EngramDoor::stream_digest(self, session_ref, end)
    }
    fn read_page(
        &self,
        session_ref: &str,
        from: u64,
        limit: u64,
    ) -> Result<thalamus_harness::agent_data::StreamPage, ErrorBody> {
        EngramDoor::read_page(self, session_ref, from, limit)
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
    /// The stream's committed floor; cut-bound replies carry it with
    /// `midstate`, the hash state of the trimmed prefix [0, floor).
    #[serde(default)]
    floor: Option<u64>,
    #[serde(default)]
    midstate: Option<Midstate>,
}
#[derive(Deserialize)]
struct Midstate {
    chaining: String,
    tail: String,
}
#[derive(Deserialize)]
struct DigestReply {
    end: u64,
    digest: String,
    floor: u64,
    midstate: Midstate,
}
#[derive(Deserialize)]
struct CheckpointReply {
    start: u64,
    end: u64,
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct TrimReply {
    requested_floor: u64,
    committed_floor: u64,
}
struct Range {
    floor: u64,
    end_offset: u64,
    digest: String,
    /// Hash state of the whole stream [0, end_offset).
    state: crate::stream_digest::State,
}

/// A read refused because the stream starts above byte zero and the caller
/// needs every byte from zero.
pub(crate) const STREAM_TRIMMED: &str = "head_stream_trimmed";
/// A read from a trimmed floor whose whole-stream digest cannot be checked
/// from what the reply carries: unbound reads have no digest or midstate.
pub(crate) const FLOOR_UNVERIFIABLE: &str = "head_stream_floor_unverifiable";

/// The hash state a read starts from. At byte zero it is SHA-256's fresh
/// state. From a trimmed floor it is the midstate a cut-bound reply carries,
/// which must describe exactly the bytes below where the read starts; a door
/// without trimming sends floor 0 and the fresh midstate, or none at all.
fn floor_start(
    from: u64,
    cut_bound: bool,
    reply: &ReadReply,
) -> Result<crate::stream_digest::State, ErrorBody> {
    match (&reply.midstate, cut_bound) {
        (Some(midstate), true) => {
            if reply.floor.unwrap_or(0) != from {
                return Err(unavailable(
                    "session door floor differs from where the read started",
                ));
            }
            crate::stream_digest::State::from_midstate(&midstate.chaining, &midstate.tail, from)
                .map_err(|e| unavailable(&format!("session door midstate refused: {e}")))
        }
        _ if from == 0 => Ok(crate::stream_digest::State::default()),
        _ => Err(unavailable(&format!(
            "{FLOOR_UNVERIFIABLE}: a read from offset {from} carries no midstate to check the stream digest"
        ))),
    }
}

/// The most specific code Engram sent: a module error frame's or a reply
/// error member's own code, which the decision code collapses for anything
/// that is not a stop code.
fn raw_code(error: &DoorError) -> &str {
    error
        .cause
        .as_ref()
        .map_or(error.code.as_str(), |cause| cause.code.as_str())
}

/// The committed floor a `below_floor` refusal names in `detail.floor`.
fn below_floor(error: &DoorError) -> Result<u64, ErrorBody> {
    error
        .cause
        .as_ref()
        .and_then(|cause| cause.detail.as_ref())
        .and_then(|detail| detail.get("floor"))
        .and_then(Value::as_u64)
        .ok_or_else(|| unavailable("session door refused below_floor without detail.floor"))
}

/// What head backup does after Engram refuses `session.checkpoint` or
/// `session.trim`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Retention {
    /// Pause the head by name until someone looks.
    Stop,
    /// Try again on a later pass, with the usual backoff.
    Retry,
    /// Engram's plane cannot trim: record it and do nothing else.
    Unsupported,
}

/// Engram's retention refusals (its `RETENTION_REFUSALS` table). Engram sends
/// every code it does not list as `unavailable`, so an unknown code is retried.
pub(crate) fn retention_class(code: &str) -> Retention {
    match code {
        "invalid_request"
        | "caller_forbidden"
        | "stream_label_too_long"
        | "checkpoint_invalid_offsets"
        | "checkpoint_unindexed"
        | "trim_checkpoint_unknown"
        | "container_handed_off" => Retention::Stop,
        "plane_version_unsupported" => Retention::Unsupported,
        _ => Retention::Retry,
    }
}

const RETENTION_REFUSED: &str = "retention_refused";

/// A refused retention call keeps Engram's own code, not the stop/retry
/// decision the admission path derives from it: admission stops on
/// `cut_pending_handoff`, but a retention call retries it.
fn retention_error(error: DoorError) -> ErrorBody {
    ErrorBody::new(
        RefusalCode::Unavailable,
        format!(
            "{RETENTION_REFUSED}: code={}; cause={:?}",
            raw_code(&error),
            error.cause
        ),
    )
}

/// The code a refused `session.checkpoint` or `session.trim` carries:
/// Engram's own code, or the client's `door_*` code when Engram never
/// answered. `None` for an error that did not come from a retention call.
pub(crate) fn retention_code(error: &ErrorBody) -> Option<&str> {
    error
        .message
        .strip_prefix(RETENTION_REFUSED)?
        .strip_prefix(": code=")?
        .split(';')
        .next()
}
const RECOVERY_REFUSED: &str = "recovery_refused";

/// A refused `session.digest` or recovery read keeps Engram's own code,
/// like a refused retention call: the admission path collapses most codes
/// to `unavailable`, but recovery stops on some and starts over on others.
fn recovery_error(error: DoorError) -> ErrorBody {
    ErrorBody::new(
        RefusalCode::Unavailable,
        format!(
            "{RECOVERY_REFUSED}: code={}; cause={:?}",
            raw_code(&error),
            error.cause
        ),
    )
}

/// The code a refused `session.digest` or recovery `session.read` carries:
/// Engram's own code, or the client's `door_*` code when Engram never
/// answered. `None` for an error that did not come from such a call.
pub(crate) fn recovery_code(error: &ErrorBody) -> Option<&str> {
    error
        .message
        .strip_prefix(RECOVERY_REFUSED)?
        .strip_prefix(": code=")?
        .split(';')
        .next()
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Offsets {
    durable_offset: u64,
    cloud_offset: u64,
    /// Digest of the durable prefix, when the door reports one. Today's Engram
    /// replies to `session.offsets`, `session.cover` and `session.admit` with
    /// the two offsets only, so this is always `None` against it.
    #[serde(default, alias = "digest")]
    durable_digest: Option<String>,
}
/// Engram's cloud copy is uploaded from what it holds locally, so it can never
/// be longer; a reply saying otherwise is not trusted for any check.
fn checked_offsets(reply: Offsets) -> Result<Offsets, ErrorBody> {
    if reply.cloud_offset > reply.durable_offset {
        return Err(unavailable("cloud offset exceeds durable offset"));
    }
    Ok(reply)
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
