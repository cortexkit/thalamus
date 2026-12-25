//! The agent stream's frame format. A stream is a sequence of frames; each is a 16-byte
//! header followed by its payload:
//!
//! ```text
//! "TAS1" | u8 kind | 3 zero bytes | u64 big-endian payload length
//! ```
//!
//! Engram treats the bytes as opaque, so the format is ours. A reader refuses an unknown
//! magic, kind or nonzero reserved byte by name: it never skips bytes it can't place.

/// The four bytes every frame starts with.
pub const MAGIC: [u8; 4] = *b"TAS1";
/// Bytes before a frame's payload.
pub const HEADER_LEN: usize = 16;
/// The layout of the frames below and of the runner-state frame a move ends with. The
/// header frame's `format` member carries it, and it is the last part of the format
/// strings an agent move names (`<harness>/<harness version>/<frame version>`). Raise it
/// whenever a change means a build that reads this version could misread the stream.
pub const FRAME_VERSION: u64 = 1;

/// What a frame does. Kinds name the operation, never a harness: record frames serve a
/// harness that stores a session as database records (OpenCode 2), file frames one that
/// stores it as a file (Pi, Claude Code). The `header` frame's `harness` decides the
/// exact payload shape.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Kind {
    /// JSON `{format, harness, session_ref, native_session, host_version, created_at_ms}`,
    /// the first frame of every stream.
    Header,
    /// JSON: the session's own record as the harness serves it.
    SessionInfo,
    /// JSON: one message record in the harness's public shape.
    RecordPut,
    /// JSON `{hash, mime, bytes}`: media a message refers to by reference.
    Blob,
    /// JSON `{ids: [...]}`: records that disappeared.
    RecordRemove,
    /// Raw bytes of the session file at the stream's file offset.
    FileAppend,
    /// Raw bytes of the whole session file, after a rewrite.
    FileSnapshot,
    /// JSON `{info, messages}`: the whole session in the harness's import shape.
    RecordSnapshot,
    /// JSON: the session's runner rows, written only by a move's export.
    RunnerState,
}

impl Kind {
    pub const ALL: [Kind; 9] = [
        Kind::Header,
        Kind::SessionInfo,
        Kind::RecordPut,
        Kind::Blob,
        Kind::RecordRemove,
        Kind::FileAppend,
        Kind::FileSnapshot,
        Kind::RecordSnapshot,
        Kind::RunnerState,
    ];

    pub fn byte(self) -> u8 {
        match self {
            Kind::Header => 1,
            Kind::SessionInfo => 2,
            Kind::RecordPut => 3,
            Kind::Blob => 4,
            Kind::RecordRemove => 5,
            Kind::FileAppend => 6,
            Kind::FileSnapshot => 7,
            Kind::RecordSnapshot => 8,
            Kind::RunnerState => 9,
        }
    }

    pub fn from_byte(byte: u8) -> Option<Kind> {
        Kind::ALL.into_iter().find(|kind| kind.byte() == byte)
    }

    pub fn name(self) -> &'static str {
        match self {
            Kind::Header => "header",
            Kind::SessionInfo => "session_info",
            Kind::RecordPut => "record_put",
            Kind::Blob => "blob",
            Kind::RecordRemove => "record_remove",
            Kind::FileAppend => "file_append",
            Kind::FileSnapshot => "file_snapshot",
            Kind::RecordSnapshot => "record_snapshot",
            Kind::RunnerState => "runner_state",
        }
    }
}

/// One encoded frame: its header and payload, ready to admit.
pub fn encode(kind: Kind, payload: &[u8]) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(HEADER_LEN + payload.len());
    bytes.extend_from_slice(&header(kind, payload.len() as u64));
    bytes.extend_from_slice(payload);
    bytes
}

/// A frame's 16 header bytes for a payload of `len` bytes.
pub fn header(kind: Kind, len: u64) -> [u8; HEADER_LEN] {
    let mut bytes = [0u8; HEADER_LEN];
    bytes[..4].copy_from_slice(&MAGIC);
    bytes[4] = kind.byte();
    bytes[8..].copy_from_slice(&len.to_be_bytes());
    bytes
}

/// Why a stream's bytes could not be read as frames, each named so a restore that
/// refuses says exactly where and why.
#[derive(Debug, PartialEq, Eq)]
pub enum DecodeError {
    /// The four bytes at `offset` are not `TAS1`.
    UnknownMagic { offset: u64 },
    /// The kind byte at `offset` names no kind this build knows.
    UnknownKind { offset: u64, kind: u8 },
    /// A reserved header byte at `offset` is not zero.
    ReservedByte { offset: u64 },
    /// The stream ended inside the frame starting at `offset`.
    Truncated { offset: u64 },
    /// The frame at `offset` declares a payload longer than this reader holds in memory.
    TooLong { offset: u64, len: u64 },
}

impl DecodeError {
    pub fn code(&self) -> &'static str {
        match self {
            DecodeError::UnknownMagic { .. } => "agent_stream_unknown_magic",
            DecodeError::UnknownKind { .. } => "agent_stream_unknown_kind",
            DecodeError::ReservedByte { .. } => "agent_stream_reserved_byte",
            DecodeError::Truncated { .. } => "agent_stream_truncated",
            DecodeError::TooLong { .. } => "agent_stream_frame_too_long",
        }
    }
}

impl std::fmt::Display for DecodeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            DecodeError::UnknownMagic { offset } => {
                write!(f, "{}: no frame magic at offset {offset}", self.code())
            }
            DecodeError::UnknownKind { offset, kind } => write!(
                f,
                "{}: frame at offset {offset} has unknown kind {kind}",
                self.code()
            ),
            DecodeError::ReservedByte { offset } => write!(
                f,
                "{}: frame at offset {offset} has a nonzero reserved byte",
                self.code()
            ),
            DecodeError::Truncated { offset } => write!(
                f,
                "{}: the stream ends inside the frame at offset {offset}",
                self.code()
            ),
            DecodeError::TooLong { offset, len } => write!(
                f,
                "{}: frame at offset {offset} declares a {len}-byte payload",
                self.code()
            ),
        }
    }
}

impl std::error::Error for DecodeError {}

/// One decoded frame and where it sits in the stream.
#[derive(Debug, PartialEq, Eq)]
pub struct Frame {
    pub kind: Kind,
    /// Stream offset of the frame's first header byte.
    pub start: u64,
    pub payload: Vec<u8>,
}

impl Frame {
    /// Stream offset just past the frame's last payload byte.
    pub fn end(&self) -> u64 {
        self.start + HEADER_LEN as u64 + self.payload.len() as u64
    }
}

/// Largest payload a decoder holds in memory. A whole-session snapshot is the largest
/// frame a producer writes; this leaves room for any session the hosts keep today while
/// refusing a corrupt length instead of trying to allocate it.
pub const MAX_PAYLOAD: u64 = 8 * 1024 * 1024 * 1024;

/// Reads frames from stream bytes fed in pages, as `session.read` returns them, in order.
/// Pages may split a frame anywhere.
pub struct Decoder {
    /// Stream offset of the first byte in `pending`.
    offset: u64,
    pending: Vec<u8>,
}

impl Decoder {
    /// A decoder for bytes starting at stream offset `start`, which must be a frame start
    /// (zero, or a trimmed stream's floor, which is a checkpoint's start).
    pub fn new(start: u64) -> Self {
        Self {
            offset: start,
            pending: Vec::new(),
        }
    }

    /// Feed the next page and return every frame it completes.
    pub fn feed(&mut self, page: &[u8]) -> Result<Vec<Frame>, DecodeError> {
        self.pending.extend_from_slice(page);
        let mut frames = Vec::new();
        let mut used = 0usize;
        loop {
            let rest = &self.pending[used..];
            if rest.len() < HEADER_LEN {
                // Check what a partial header already shows, so a wrong magic is named at
                // once rather than when the header completes.
                check_prefix(rest, self.offset)?;
                break;
            }
            let (kind, len) = parse_header(rest, self.offset)?;
            let total = HEADER_LEN as u64 + len;
            if (rest.len() as u64) < total {
                break;
            }
            let payload = rest[HEADER_LEN..total as usize].to_vec();
            frames.push(Frame {
                kind,
                start: self.offset,
                payload,
            });
            used += total as usize;
            self.offset += total;
        }
        self.pending.drain(..used);
        Ok(frames)
    }

    /// Stream offset of the next frame this decoder expects.
    pub fn offset(&self) -> u64 {
        self.offset
    }

    /// Bytes after the last complete frame, including a partial frame's header.
    pub(crate) fn tail(&self) -> &[u8] {
        &self.pending
    }

    /// Confirm the stream ended on a frame boundary.
    pub fn finish(&self) -> Result<(), DecodeError> {
        if self.pending.is_empty() {
            Ok(())
        } else {
            Err(DecodeError::Truncated {
                offset: self.offset,
            })
        }
    }
}

fn check_prefix(bytes: &[u8], offset: u64) -> Result<(), DecodeError> {
    let magic = bytes.len().min(4);
    if bytes[..magic] != MAGIC[..magic] {
        return Err(DecodeError::UnknownMagic { offset });
    }
    if bytes.len() > 4 && Kind::from_byte(bytes[4]).is_none() {
        return Err(DecodeError::UnknownKind {
            offset,
            kind: bytes[4],
        });
    }
    if bytes.len() > 5 && bytes[5..bytes.len().min(8)].iter().any(|b| *b != 0) {
        return Err(DecodeError::ReservedByte { offset });
    }
    Ok(())
}

pub(crate) fn parse_header(bytes: &[u8], offset: u64) -> Result<(Kind, u64), DecodeError> {
    check_prefix(&bytes[..HEADER_LEN], offset)?;
    let kind = Kind::from_byte(bytes[4]).expect("checked above");
    let len = u64::from_be_bytes(bytes[8..16].try_into().expect("eight bytes"));
    if len > MAX_PAYLOAD {
        return Err(DecodeError::TooLong { offset, len });
    }
    Ok((kind, len))
}
