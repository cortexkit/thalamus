//! Engram's `session-door` methods, as the producer and the restore call them. The door
//! moves opaque bytes: admit at the durable end, read flat ranges, and report offsets,
//! digests, checkpoints and trims.
//! What a refusal means is decided by [`super::refusals`], from Engram's own table.
use super::refusals::{self, Next};
use serde::Deserialize;
use serde_json::{json, Value};

/// Raw bytes one `session.admit` may carry, and the largest `session.read` limit.
pub const PAYLOAD_CAP: usize = 1_048_576;
pub(super) const OFFSETS_WATCH: &str = "session.offsets_watch";

/// One session-door call: the method name and its JSON params, answered with the
/// reply's `result` or the refusal. Implemented by the live subc transport and by the
/// stand-in door the tests use.
#[async_trait::async_trait]
pub trait Transport: Send + Sync {
    async fn call(&self, method: &str, params: Value) -> Result<Value, DoorError>;

    /// Follow the offsets for one container until the watch is refused or ends.
    async fn follow_offsets(
        &self,
        _container: &str,
        _notice: &(dyn Fn(Offsets) + Send + Sync),
    ) -> DoorError {
        DoorError::new(
            "unavailable",
            "this transport does not serve offsets watches",
        )
    }
}

/// A refused or failed door call.
#[derive(Clone, Debug, PartialEq)]
pub struct DoorError {
    /// Engram's refusal code, or `unavailable` when the call never got Engram's answer
    /// (the transport failed, or the reply couldn't be read).
    pub code: String,
    /// The refusal's `detail` object, carrying fields such as `expectedOffset`.
    pub detail: Option<Value>,
    /// Why, in prose: Engram's message or the transport's failure. Never payload bytes.
    pub message: String,
}

impl DoorError {
    pub fn new(code: &str, message: impl Into<String>) -> Self {
        Self {
            code: code.into(),
            detail: None,
            message: message.into(),
        }
    }

    /// A reply that didn't have the shape the contract gives it. Retried like any call
    /// whose answer couldn't be read.
    pub fn malformed(method: &str, why: impl std::fmt::Display) -> Self {
        Self::new("unavailable", format!("{method} reply unreadable: {why}"))
    }

    /// A number in the refusal's `detail`, such as `expectedOffset` or `floor`.
    pub fn detail_u64(&self, field: &str) -> Option<u64> {
        self.detail.as_ref()?.get(field)?.as_u64()
    }

    /// Whether the service doesn't know the operation, as an older one answers.
    pub fn is_unknown_operation(&self) -> bool {
        let names_service = || {
            let detail = self.detail.as_ref();
            detail.is_some_and(|detail| detail["service"].is_string())
        };
        ["unknown_method", "unknown_operation"].contains(&self.code.as_str())
            || (self.code == "invalid_request" && names_service())
    }

    /// What Engram's table says to do after `method` was refused this way.
    pub fn next(&self, method: &str) -> Next {
        refusals::next(method, &self.code)
    }
}

impl std::fmt::Display for DoorError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}: {}", self.code, self.message)
    }
}

impl std::error::Error for DoorError {}

/// `{durableOffset, cloudOffset, cloudBackup}` for our stream in one container.
/// `session.admit` and older Engram builds send no `cloudBackup`; it then reads as true.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Offsets {
    pub durable_offset: u64,
    pub cloud_offset: u64,
    /// False while this computer has no cloud backup (unenrolled or purged): Engram then
    /// keeps the stream locally only, and `cloudOffset` stays at zero.
    #[serde(default = "backed_up")]
    pub cloud_backup: bool,
}

fn backed_up() -> bool {
    true
}

impl Default for Offsets {
    fn default() -> Self {
        Self {
            durable_offset: 0,
            cloud_offset: 0,
            cloud_backup: true,
        }
    }
}

impl Offsets {
    /// How far Engram holds the stream for good: the cloud's end when this computer
    /// backs up, and the local end when it doesn't. Without a cloud copy, admitted bytes
    /// have nowhere further to reach, so pacing and the frames awaiting confirmation
    /// follow the local end; following the cloud's zero instead would stall the stream
    /// at its first window.
    pub fn covered(&self) -> u64 {
        if self.cloud_backup {
            self.cloud_offset
        } else {
            self.durable_offset
        }
    }
}

/// Who may write a chat's stream, from `session.status`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Place {
    /// This computer holds the stream.
    ThisComputer,
    /// The cloud holds it, and this computer may go on with it.
    Free,
    /// A different computer of the person holds it.
    AnotherComputer,
    /// It was moved or archived, and nobody has written since.
    MovedAway,
    /// Neither this computer nor the cloud has it.
    None,
    /// It can't be told now.
    Unavailable,
}

impl<'de> Deserialize<'de> for Place {
    fn deserialize<D: serde::Deserializer<'de>>(from: D) -> Result<Self, D::Error> {
        Ok(match String::deserialize(from)?.as_str() {
            "this_computer" => Self::ThisComputer,
            "free" => Self::Free,
            "moved_away" => Self::MovedAway,
            "none" => Self::None,
            "unavailable" => Self::Unavailable,
            // What isn't known must not bring a chat back a second time.
            _ => Self::AnotherComputer,
        })
    }
}

/// `session.status`'s answer.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Status {
    pub place: Place,
    /// The last holder's claim still runs.
    #[serde(default)]
    pub in_use: bool,
    #[serde(default)]
    pub computer_name: Option<String>,
}

/// `session.digest`'s answer: SHA-256 over `[0, end)`, and the committed trim floor with
/// the hash state there.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize, serde::Serialize)]
pub struct Digest {
    pub end: u64,
    pub digest: String,
    pub floor: u64,
    pub midstate: Midstate,
}

/// SHA-256's running state at a stream offset, as Engram encodes it: the eight chaining
/// words (hex, big-endian) and the unprocessed tail (hex, under 64 bytes).
#[derive(Clone, Debug, PartialEq, Eq, Deserialize, serde::Serialize)]
pub struct Midstate {
    pub chaining: String,
    pub tail: String,
}

/// One unbound `session.read` page.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Page {
    pub bytes: Vec<u8>,
    pub from_offset: u64,
    pub end_offset: u64,
    pub stream_end: u64,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ReadReply {
    bytes: String,
    from_offset: u64,
    end_offset: u64,
    stream_end: u64,
}

impl ReadReply {
    fn page(self, from: u64, limit: u64) -> Result<Page, DoorError> {
        let bytes = unhex(&self.bytes)
            .ok_or_else(|| DoorError::malformed("session.read", "bytes are not lowercase hex"))?;
        if self.from_offset != from
            || self.end_offset.checked_sub(from) != Some(bytes.len() as u64)
            || bytes.len() as u64 > limit
            || self.end_offset > self.stream_end
            || (bytes.is_empty() && from != self.stream_end)
        {
            return Err(DoorError::malformed(
                "session.read",
                "the page doesn't match its request",
            ));
        }
        Ok(Page {
            bytes,
            from_offset: from,
            end_offset: self.end_offset,
            stream_end: self.stream_end,
        })
    }
}

/// The door's methods over a [`Transport`], each checking its reply's shape.
pub struct Door<T: ?Sized> {
    transport: std::sync::Arc<T>,
    read_slots: Option<std::sync::Arc<tokio::sync::Semaphore>>,
}

impl<T: ?Sized> Clone for Door<T> {
    fn clone(&self) -> Self {
        Self {
            transport: self.transport.clone(),
            read_slots: self.read_slots.clone(),
        }
    }
}

impl<T: Transport + ?Sized> Door<T> {
    pub fn new(transport: std::sync::Arc<T>) -> Self {
        Self {
            transport,
            read_slots: None,
        }
    }

    /// A handle whose clones share a limit on simultaneous read pages, not other calls.
    pub(super) fn with_read_limit(&self, max_reads: usize) -> Self {
        Self {
            transport: self.transport.clone(),
            read_slots: Some(std::sync::Arc::new(tokio::sync::Semaphore::new(max_reads))),
        }
    }

    async fn call<R: serde::de::DeserializeOwned>(
        &self,
        method: &str,
        params: Value,
    ) -> Result<R, DoorError> {
        let reply = self.transport.call(method, params).await?;
        serde_json::from_value(reply).map_err(|error| DoorError::malformed(method, error))
    }

    /// Append `bytes` at `from`, which must be the stream's durable end. At most
    /// [`PAYLOAD_CAP`] bytes; the caller never sends more.
    pub async fn admit(
        &self,
        container: &str,
        from: u64,
        bytes: &[u8],
    ) -> Result<Offsets, DoorError> {
        debug_assert!(bytes.len() <= PAYLOAD_CAP);
        let offsets: Offsets = self
            .call(
                "session.admit",
                json!({"sessionRef": container, "fromOffset": from, "bytes": hex(bytes)}),
            )
            .await?;
        checked("session.admit", offsets)
    }

    /// Where Engram stands, from its local store only: never waits on an upload.
    pub async fn offsets(&self, container: &str) -> Result<Offsets, DoorError> {
        let offsets = self
            .call("session.offsets", json!({"sessionRef": container}))
            .await?;
        checked("session.offsets", offsets)
    }

    /// Who may write the stream in `container`. Writes nothing and takes nothing over. For a
    /// container that this computer never held, it asks the cloud.
    pub async fn place(&self, container: &str) -> Result<Status, DoorError> {
        self.call("session.status", json!({"sessionRef": container}))
            .await
    }

    /// The question of [`Self::place`] to an Engram without `session.status`: an empty write at
    /// an offset that no stream has. It writes nothing and takes nothing over. For a stream that
    /// this computer doesn't hold, Engram can't tell this way whether the chat goes on elsewhere;
    /// that is answered as [`Place::Unavailable`].
    pub(super) async fn probe(&self, container: &str) -> Result<Place, DoorError> {
        const NOWHERE: u64 = 9_007_199_254_740_991;
        let Err(error) = self.admit(container, NOWHERE, b"").await else {
            return Ok(Place::ThisComputer);
        };
        match error.code.as_str() {
            "offset_mismatch" => match error.detail_u64("expectedOffset") {
                Some(end) if end > 0 => Ok(Place::ThisComputer),
                _ => Ok(Place::Unavailable),
            },
            "container_handed_off" | "cut_pending_handoff" | "lease_held_elsewhere" => {
                Ok(Place::AnotherComputer)
            }
            _ => Err(error),
        }
    }

    pub async fn discard(&self, container: &str) -> Result<u64, DoorError> {
        #[derive(serde::Deserialize)]
        struct Reply {
            floor: u64,
        }
        let reply: Reply = self
            .call("session.discard", json!({"sessionRef": container}))
            .await?;
        Ok(reply.floor)
    }

    pub(super) async fn follow_offsets(
        &self,
        container: &str,
        notice: &(dyn Fn(Offsets) + Send + Sync),
    ) -> DoorError {
        self.transport.follow_offsets(container, notice).await
    }

    /// Upload everything admitted and wait for the cloud to confirm it. Can take minutes.
    pub async fn cover(&self, container: &str) -> Result<Offsets, DoorError> {
        let offsets = self
            .call("session.cover", json!({"sessionRef": container}))
            .await?;
        checked("session.cover", offsets)
    }

    /// SHA-256 of our stream's bytes `[0, end)` (the durable end when `None`).
    pub async fn digest(&self, container: &str, end: Option<u64>) -> Result<Digest, DoorError> {
        let mut params = json!({"sessionRef": container});
        if let Some(end) = end {
            params["end"] = json!(end);
        }
        let reply: Digest = self.call("session.digest", params).await?;
        if !is_digest(&reply.digest)
            || reply.floor > reply.end
            || end.is_some_and(|end| end != reply.end)
        {
            return Err(DoorError::malformed(
                "session.digest",
                "end, floor and digest disagree",
            ));
        }
        Ok(reply)
    }

    /// One page of at most `limit` bytes from `from`.
    pub async fn read(&self, container: &str, from: u64, limit: u64) -> Result<Page, DoorError> {
        let _slot = match &self.read_slots {
            Some(slots) => Some(slots.acquire().await.expect("read slots are never closed")),
            None => None,
        };
        let limit = limit.clamp(1, PAYLOAD_CAP as u64);
        let reply: ReadReply = self
            .call(
                "session.read",
                json!({"sessionRef": container, "fromOffset": from, "limit": limit}),
            )
            .await?;
        reply.page(from, limit)
    }

    /// Read one page under a sealed cut; the door authenticates the cut's digest and floor.
    pub async fn read_cut(
        &self,
        cut: &str,
        container: &str,
        from: u64,
    ) -> Result<(Page, Digest), DoorError> {
        self.cut_page(cut, container, from, PAYLOAD_CAP as u64)
            .await
    }

    /// Ask for the frozen cut item without reading its payload. The read at its
    /// end works even when all preceding bytes have been trimmed.
    pub(crate) async fn cut_metadata(
        &self,
        cut: &str,
        container: &str,
    ) -> Result<Digest, DoorError> {
        const MAX_JSON_INTEGER: u64 = 9_007_199_254_740_991;
        let end = match self.cut_page(cut, container, MAX_JSON_INTEGER, 0).await {
            Ok((_, digest)) => return Ok(digest),
            Err(error) if error.code == "offset_out_of_range" => error
                .detail_u64("streamEnd")
                .filter(|&end| end < MAX_JSON_INTEGER)
                .ok_or_else(|| {
                    DoorError::malformed("session.read", "missing or invalid streamEnd")
                })?,
            Err(error) => return Err(error),
        };
        let (_, digest) = self.cut_page(cut, container, end, 0).await?;
        if digest.end != end {
            return Err(DoorError::malformed("session.read", "the cut end changed"));
        }
        Ok(digest)
    }

    async fn cut_page(
        &self,
        cut: &str,
        container: &str,
        from: u64,
        limit: u64,
    ) -> Result<(Page, Digest), DoorError> {
        #[derive(Deserialize)]
        struct CutReply {
            #[serde(flatten)]
            data: ReadReply,
            digest: String,
            floor: u64,
            midstate: Midstate,
        }
        let reply: CutReply = self
            .call(
                "session.read",
                json!({
                    "cutId": cut, "sessionRef": container, "fromOffset": from, "limit": limit,
                }),
            )
            .await?;
        if !is_digest(&reply.digest) || reply.floor > from {
            return Err(DoorError::malformed(
                "session.read",
                "invalid cut digest or floor",
            ));
        }
        let digest = Digest {
            end: reply.data.stream_end,
            digest: reply.digest,
            floor: reply.floor,
            midstate: reply.midstate,
        };
        Ok((reply.data.page(from, limit)?, digest))
    }

    /// Declare `[start, end)` a self-contained checkpoint. Engram keeps the larger end
    /// when a start is declared again.
    pub async fn checkpoint(
        &self,
        container: &str,
        start: u64,
        end: u64,
    ) -> Result<(u64, u64), DoorError> {
        #[derive(Deserialize)]
        struct Reply {
            start: u64,
            end: u64,
        }
        let reply: Reply = self
            .call(
                "session.checkpoint",
                json!({"sessionRef": container, "start": start, "end": end}),
            )
            .await?;
        if reply.start != start || reply.end < end {
            return Err(DoorError::malformed(
                "session.checkpoint",
                "Engram recorded a different checkpoint",
            ));
        }
        Ok((reply.start, reply.end))
    }

    /// Ask Engram to release the stream below `floor`, a declared checkpoint's start.
    /// Returns the requested and the committed floor; the commit can lag the request.
    pub async fn trim(&self, container: &str, floor: u64) -> Result<(u64, u64), DoorError> {
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct Reply {
            requested_floor: u64,
            committed_floor: u64,
        }
        let reply: Reply = self
            .call(
                "session.trim",
                json!({"sessionRef": container, "floor": floor}),
            )
            .await?;
        Ok((reply.requested_floor, reply.committed_floor))
    }
}

/// Engram's cloud copy is uploaded from what it holds locally, so it can never be
/// longer; a reply saying otherwise is not trusted.
pub(super) fn checked(method: &str, offsets: Offsets) -> Result<Offsets, DoorError> {
    if offsets.cloud_offset > offsets.durable_offset {
        return Err(DoorError::malformed(
            method,
            "cloudOffset is past durableOffset",
        ));
    }
    Ok(offsets)
}

pub fn hex(bytes: &[u8]) -> String {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    let mut text = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        text.push(DIGITS[(byte >> 4) as usize] as char);
        text.push(DIGITS[(byte & 15) as usize] as char);
    }
    text
}

pub fn unhex(text: &str) -> Option<Vec<u8>> {
    if !text.len().is_multiple_of(2) {
        return None;
    }
    let digit = |byte: u8| match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        _ => None,
    };
    text.as_bytes()
        .chunks(2)
        .map(|pair| Some(digit(pair[0])? << 4 | digit(pair[1])?))
        .collect()
}

fn is_digest(text: &str) -> bool {
    text.len() == 64 && unhex(text).is_some()
}
