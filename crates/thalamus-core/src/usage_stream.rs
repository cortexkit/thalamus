//! Bounded usage-event retention for streaming Anthropic responses.
//!
//! Capturing a response prefix is insufficient for accounting: final output usage can
//! arrive after an arbitrarily long content stream. This collector consumes the entire
//! decoded SSE stream but retains only the opening and terminal usage events. Transport
//! decoding and persistence belong to the caller.

use std::sync::atomic::{AtomicU64, Ordering};

use serde::Serialize;

use crate::usage_facts::{measure_from_sse, MeasuredTokens, UsageFact};

const MAX_EVENT_BYTES: usize = 64 * 1024;
/// Identity input is decoded byte-for-byte, so this is also its decoded work budget.
pub(crate) const IDENTITY_INPUT_STEP_BYTES: usize = 64 * 1024;
/// Hard output buffer bound for one gzip decoder step, independent of compression ratio.
pub(crate) const MAX_GZIP_DECODED_STEP_BYTES: u64 = 64 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StreamStatus {
    Complete,
    Incomplete,
    Invalid,
    EventTooLarge,
    DecodeError,
    UnsupportedEncoding,
}

impl StreamStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Complete => "completed",
            Self::Incomplete => "incomplete",
            Self::Invalid => "invalid",
            Self::EventTooLarge => "event_too_large",
            Self::DecodeError => "decode_error",
            Self::UnsupportedEncoding => "unsupported_encoding",
        }
    }
}

pub const TERMINAL_STATUSES: [&str; 6] = [
    "completed",
    "incomplete",
    "invalid",
    "event_too_large",
    "decode_error",
    "unsupported_encoding",
];

/// Counters sourced from the response collectors themselves. Parsing outcomes remain
/// separate from collection failures: an invalid provider stream is still a durable fact,
/// while a missing ledger or unusable identity means no fact could be written at all.
#[derive(Default)]
pub struct UsageFactStats {
    recorded: AtomicU64,
    collection_failures: AtomicU64,
    completed: AtomicU64,
    incomplete: AtomicU64,
    invalid: AtomicU64,
    event_too_large: AtomicU64,
    decode_error: AtomicU64,
    unsupported_encoding: AtomicU64,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
pub struct UsageFactStatsSnapshot {
    pub recorded: u64,
    pub collection_failures: u64,
    pub completed: u64,
    pub incomplete: u64,
    pub invalid: u64,
    pub event_too_large: u64,
    pub decode_error: u64,
    pub unsupported_encoding: u64,
}

impl UsageFactStats {
    pub fn record_status(&self, status: StreamStatus) {
        let counter = match status {
            StreamStatus::Complete => &self.completed,
            StreamStatus::Incomplete => &self.incomplete,
            StreamStatus::Invalid => &self.invalid,
            StreamStatus::EventTooLarge => &self.event_too_large,
            StreamStatus::DecodeError => &self.decode_error,
            StreamStatus::UnsupportedEncoding => &self.unsupported_encoding,
        };
        counter.fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_persisted(&self) {
        self.recorded.fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_collection_failure(&self) {
        self.collection_failures.fetch_add(1, Ordering::Relaxed);
    }

    pub fn snapshot(&self) -> UsageFactStatsSnapshot {
        UsageFactStatsSnapshot {
            recorded: self.recorded.load(Ordering::Relaxed),
            collection_failures: self.collection_failures.load(Ordering::Relaxed),
            completed: self.completed.load(Ordering::Relaxed),
            incomplete: self.incomplete.load(Ordering::Relaxed),
            invalid: self.invalid.load(Ordering::Relaxed),
            event_too_large: self.event_too_large.load(Ordering::Relaxed),
            decode_error: self.decode_error.load(Ordering::Relaxed),
            unsupported_encoding: self.unsupported_encoding.load(Ordering::Relaxed),
        }
    }
}

pub struct StreamUsage {
    pub measurement: Option<(MeasuredTokens, Option<String>)>,
    pub status: StreamStatus,
}

impl StreamUsage {
    /// Preserve every observed quantity, including input on an interrupted response.
    /// The closed status vocabulary travels with the fact, independent of measurements.
    pub fn into_fact(
        self,
        exchange_id: u64,
        occurred_at_ms: Option<i64>,
        emitted_at_ms: i64,
        charge_basis: String,
        vendor_request_id: Option<String>,
    ) -> UsageFact {
        let (tokens, model) = self.measurement.unwrap_or_default();
        UsageFact {
            exchange_id,
            occurred_at_ms,
            emitted_at_ms,
            charge_basis,
            model,
            vendor_request_id,
            terminal_status: Some(self.status.as_str().to_owned()),
            tokens,
        }
    }
}

#[derive(Default)]
pub struct UsageStream {
    line: Vec<u8>,
    data: Vec<u8>,
    opening: Option<String>,
    terminal: Option<String>,
    stopped: bool,
    failure: Option<StreamStatus>,
}

impl UsageStream {
    pub fn push(&mut self, bytes: &[u8]) {
        if self.failure.is_some() {
            return;
        }
        for &byte in bytes {
            if byte == b'\n' {
                self.consume_line();
                if self.failure.is_some() {
                    return;
                }
            } else if self.line.len() + self.data.len() >= MAX_EVENT_BYTES {
                self.failure = Some(StreamStatus::EventTooLarge);
                self.line.clear();
                self.data.clear();
                return;
            } else {
                self.line.push(byte);
            }
        }
    }

    fn consume_line(&mut self) {
        if self.line.last() == Some(&b'\r') {
            self.line.pop();
        }
        if self.line.is_empty() {
            if !self.data.is_empty() {
                self.consume_event();
                self.data.clear();
            }
        } else if let Some(mut value) = self.line.strip_prefix(b"data:") {
            if value.first() == Some(&b' ') {
                value = &value[1..];
            }
            if !self.data.is_empty() {
                self.data.push(b'\n');
            }
            self.data.extend_from_slice(value);
        }
        self.line.clear();
    }

    fn consume_event(&mut self) {
        let Ok(value) = serde_json::from_slice::<serde_json::Value>(&self.data) else {
            self.failure = Some(StreamStatus::Invalid);
            return;
        };
        let Some(kind) = value.get("type").and_then(|kind| kind.as_str()) else {
            self.failure = Some(StreamStatus::Invalid);
            return;
        };
        if self.stopped {
            self.failure = Some(StreamStatus::Invalid);
            return;
        }
        match kind {
            "message_start" if self.opening.is_none() => {
                if !value
                    .get("message")
                    .is_some_and(serde_json::Value::is_object)
                {
                    self.failure = Some(StreamStatus::Invalid);
                    return;
                }
                self.opening = Some(format!("data: {value}\n\n"));
                if !valid_usage(value.get("message").and_then(|m| m.get("usage"))) {
                    self.failure = Some(StreamStatus::Invalid);
                }
            }
            "message_delta" if self.opening.is_some() && self.terminal.is_none() => {
                // A second terminal delta is a protocol change, not a replacement value.
                self.terminal = Some(format!("data: {value}\n\n"));
                if !valid_usage(value.get("usage")) {
                    self.failure = Some(StreamStatus::Invalid);
                }
            }
            "message_stop" if self.opening.is_some() && self.terminal.is_some() => {
                self.stopped = true;
            }
            "ping" => {}
            "content_block_start" | "content_block_delta" | "content_block_stop"
                if self.opening.is_some() && self.terminal.is_none() => {}
            _ => self.failure = Some(StreamStatus::Invalid),
        }
    }

    /// A transport error overrides semantic completion: bytes received before an error
    /// remain observed measurements, but cannot be advertised as a complete response.
    pub fn finish(self, clean_eof: bool) -> StreamUsage {
        let status = self.failure.unwrap_or({
            if clean_eof && self.stopped && self.line.is_empty() && self.data.is_empty() {
                StreamStatus::Complete
            } else {
                StreamStatus::Incomplete
            }
        });
        let mut retained = self.opening.unwrap_or_default();
        if let Some(terminal) = self.terminal {
            retained.push_str(&terminal);
        }
        StreamUsage {
            measurement: measure_from_sse(&retained),
            status,
        }
    }
}

fn valid_usage(usage: Option<&serde_json::Value>) -> bool {
    let Some(usage) = usage else {
        return true;
    };
    let Some(object) = usage.as_object() else {
        return false;
    };
    for key in [
        "input_tokens",
        "output_tokens",
        "cache_read_input_tokens",
        "cache_creation_input_tokens",
        "ephemeral_5m_input_tokens",
        "ephemeral_1h_input_tokens",
        "thinking_tokens",
    ] {
        if let Some(value) = object.get(key) {
            if !value.as_u64().is_some_and(|v| i64::try_from(v).is_ok()) {
                return false;
            }
        }
    }
    for nested in ["cache_creation", "output_tokens_details"] {
        if !valid_usage(object.get(nested)) {
            return false;
        }
    }
    true
}

impl std::io::Write for UsageStream {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.push(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// Incrementally decode supported transport encodings without buffering the response.
/// Gzip trailer validation is required even when message_stop has already arrived.
pub struct EncodedUsageStream {
    decoder: UsageDecoder,
    failed: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct UsagePushStep {
    /// Bytes consumed from the caller-provided slice.
    pub(crate) consumed: usize,
    pub(crate) decoded: u64,
    /// Bytes consumed from bounded gzip state retained during an earlier call.
    pub(crate) internal_consumed: usize,
}

impl UsagePushStep {
    pub(crate) fn made_progress(self) -> bool {
        self.consumed > 0 || self.decoded > 0 || self.internal_consumed > 0
    }
}

enum UsageDecoder {
    Identity(UsageStream),
    Gzip(Box<GzipUsageDecoder>),
    Unsupported,
}

const MAX_GZIP_HEADER_BYTES: usize = 64 * 1024;

#[derive(Clone, Copy, PartialEq, Eq)]
enum GzipPhase {
    Header,
    Deflate,
    Trailer,
    Done,
}

struct GzipUsageDecoder {
    decoder: flate2::Decompress,
    collector: UsageStream,
    phase: GzipPhase,
    pending: Vec<u8>,
    trailer: Vec<u8>,
    crc: flate2::Crc,
    decoded_size: u32,
    drain_pending: bool,
}

impl GzipUsageDecoder {
    fn new() -> Self {
        Self {
            decoder: flate2::Decompress::new(false),
            collector: UsageStream::default(),
            phase: GzipPhase::Header,
            pending: Vec::new(),
            trailer: Vec::with_capacity(8),
            crc: flate2::Crc::new(),
            decoded_size: 0,
            drain_pending: false,
        }
    }

    fn push_step(&mut self, bytes: &[u8]) -> Result<UsagePushStep, ()> {
        match self.phase {
            GzipPhase::Header => self.push_header(bytes),
            GzipPhase::Deflate => self.push_deflate(bytes),
            GzipPhase::Trailer => self.push_trailer(bytes),
            GzipPhase::Done => Err(()),
        }
    }

    fn push_header(&mut self, bytes: &[u8]) -> Result<UsagePushStep, ()> {
        let consumed = bytes
            .len()
            .min(MAX_GZIP_HEADER_BYTES.saturating_sub(self.pending.len()));
        self.pending.extend_from_slice(&bytes[..consumed]);
        match gzip_header_len(&self.pending)? {
            Some(header_len) => {
                self.pending.drain(..header_len);
                self.phase = GzipPhase::Deflate;
            }
            None if self.pending.len() == MAX_GZIP_HEADER_BYTES => return Err(()),
            None => {}
        }
        Ok(UsagePushStep {
            consumed,
            decoded: 0,
            internal_consumed: 0,
        })
    }

    fn push_deflate(&mut self, bytes: &[u8]) -> Result<UsagePushStep, ()> {
        let using_pending = !self.pending.is_empty();
        let input = if using_pending {
            self.pending.as_slice()
        } else {
            bytes
        };
        // Empty DEFLATE blocks can consume encoded bytes without filling the output
        // buffer. Bound both sides so one step cannot scan an arbitrarily large frame.
        let input = &input[..input.len().min(IDENTITY_INPUT_STEP_BYTES)];
        let before_in = self.decoder.total_in();
        let before_out = self.decoder.total_out();
        let mut output = [0_u8; MAX_GZIP_DECODED_STEP_BYTES as usize];
        let status = self
            .decoder
            .decompress(input, &mut output, flate2::FlushDecompress::None)
            .map_err(|_| ())?;
        let consumed = (self.decoder.total_in() - before_in) as usize;
        let decoded = self.decoder.total_out() - before_out;
        let output = &output[..decoded as usize];
        self.crc.update(output);
        // Gzip ISIZE is defined modulo 2^32.
        self.decoded_size = self.decoded_size.wrapping_add(output.len() as u32);
        self.collector.push(output);
        if using_pending {
            self.pending.drain(..consumed);
        }
        self.drain_pending = decoded == MAX_GZIP_DECODED_STEP_BYTES;
        if status == flate2::Status::StreamEnd {
            self.phase = GzipPhase::Trailer;
            self.drain_pending = false;
        }
        Ok(UsagePushStep {
            consumed: if using_pending { 0 } else { consumed },
            decoded,
            internal_consumed: if using_pending { consumed } else { 0 },
        })
    }

    fn push_trailer(&mut self, bytes: &[u8]) -> Result<UsagePushStep, ()> {
        let using_pending = !self.pending.is_empty();
        let input = if using_pending {
            self.pending.as_slice()
        } else {
            bytes
        };
        let take = input.len().min(8 - self.trailer.len());
        self.trailer.extend_from_slice(&input[..take]);
        if using_pending {
            self.pending.drain(..take);
        }
        if self.trailer.len() == 8 {
            let expected_crc = u32::from_le_bytes(self.trailer[..4].try_into().map_err(|_| ())?);
            let expected_size = u32::from_le_bytes(self.trailer[4..].try_into().map_err(|_| ())?);
            if expected_crc != self.crc.sum() || expected_size != self.decoded_size {
                return Err(());
            }
            self.phase = GzipPhase::Done;
        }
        Ok(UsagePushStep {
            consumed: if using_pending { 0 } else { take },
            decoded: 0,
            internal_consumed: if using_pending { take } else { 0 },
        })
    }

    fn ended(&self) -> bool {
        self.phase == GzipPhase::Done && self.pending.is_empty()
    }
}

fn gzip_header_len(header: &[u8]) -> Result<Option<usize>, ()> {
    if header.len() < 10 {
        return Ok(None);
    }
    if header[0..3] != [0x1f, 0x8b, 8] || header[3] & 0xe0 != 0 {
        return Err(());
    }
    let flags = header[3];
    let mut offset = 10;
    if flags & 0x04 != 0 {
        if header.len() < offset + 2 {
            return Ok(None);
        }
        let extra_len = u16::from_le_bytes([header[offset], header[offset + 1]]) as usize;
        offset = offset.checked_add(2 + extra_len).ok_or(())?;
        if header.len() < offset {
            return Ok(None);
        }
    }
    for flag in [0x08, 0x10] {
        if flags & flag != 0 {
            let Some(end) = header[offset..].iter().position(|byte| *byte == 0) else {
                return Ok(None);
            };
            offset = offset.checked_add(end + 1).ok_or(())?;
        }
    }
    if flags & 0x02 != 0 {
        let end = offset.checked_add(2).ok_or(())?;
        if header.len() < end {
            return Ok(None);
        }
        let mut crc = flate2::Crc::new();
        crc.update(&header[..offset]);
        let expected = u16::from_le_bytes([header[offset], header[offset + 1]]);
        if expected != crc.sum() as u16 {
            return Err(());
        }
        offset = end;
    }
    Ok(Some(offset))
}

impl EncodedUsageStream {
    pub fn new(encoding: Option<&str>) -> Self {
        let decoder = match encoding.map(str::trim) {
            None | Some("") => UsageDecoder::Identity(UsageStream::default()),
            Some(value) if value.eq_ignore_ascii_case("identity") => {
                UsageDecoder::Identity(UsageStream::default())
            }
            Some(value) if value.eq_ignore_ascii_case("gzip") => {
                UsageDecoder::Gzip(Box::new(GzipUsageDecoder::new()))
            }
            Some(_) => UsageDecoder::Unsupported,
        };
        Self {
            decoder,
            failed: false,
        }
    }

    pub fn push(&mut self, bytes: &[u8]) {
        let mut consumed = 0;
        while consumed < bytes.len() || self.has_pending_work() {
            let step = self.push_step(&bytes[consumed..]);
            if !step.made_progress() {
                break;
            }
            consumed += step.consumed;
        }
    }

    /// Decode one bounded input step and report its actual decoded-byte effect. The proxy
    /// performs at most one step before yielding, rather than treating an encoded frame as
    /// the unit of synchronous work.
    pub(crate) fn push_step(&mut self, bytes: &[u8]) -> UsagePushStep {
        if bytes.is_empty() && !self.has_pending_work() {
            return UsagePushStep {
                consumed: 0,
                decoded: 0,
                internal_consumed: 0,
            };
        }
        if self.failed {
            return UsagePushStep {
                consumed: bytes.len().min(IDENTITY_INPUT_STEP_BYTES),
                decoded: 0,
                internal_consumed: 0,
            };
        }
        match &mut self.decoder {
            UsageDecoder::Identity(collector) => {
                let consumed = bytes.len().min(IDENTITY_INPUT_STEP_BYTES);
                collector.push(&bytes[..consumed]);
                UsagePushStep {
                    consumed,
                    decoded: consumed as u64,
                    internal_consumed: 0,
                }
            }
            UsageDecoder::Gzip(decoder) => {
                if decoder.ended() {
                    self.failed = true;
                    return UsagePushStep {
                        consumed: bytes.len().min(IDENTITY_INPUT_STEP_BYTES),
                        decoded: 0,
                        internal_consumed: 0,
                    };
                }
                match decoder.push_step(bytes) {
                    Ok(step) => step,
                    Err(_) => {
                        self.failed = true;
                        UsagePushStep {
                            consumed: bytes.len().min(IDENTITY_INPUT_STEP_BYTES),
                            decoded: 0,
                            internal_consumed: 0,
                        }
                    }
                }
            }
            UsageDecoder::Unsupported => UsagePushStep {
                consumed: bytes.len().min(IDENTITY_INPUT_STEP_BYTES),
                decoded: 0,
                internal_consumed: 0,
            },
        }
    }

    pub(crate) fn has_pending_work(&self) -> bool {
        matches!(&self.decoder, UsageDecoder::Gzip(decoder)
            if decoder.phase != GzipPhase::Header
                && (!decoder.pending.is_empty() || decoder.drain_pending))
    }

    pub fn finish(self, clean_eof: bool) -> StreamUsage {
        match self.decoder {
            UsageDecoder::Identity(collector) => collector.finish(clean_eof),
            UsageDecoder::Gzip(decoder) => {
                let ended = decoder.ended();
                let mut result = decoder.collector.finish(clean_eof);
                if self.failed || !ended {
                    result.status = StreamStatus::DecodeError;
                }
                result
            }
            UsageDecoder::Unsupported => StreamUsage {
                measurement: None,
                status: StreamStatus::UnsupportedEncoding,
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const OPEN: &str = "data: {\"type\":\"message_start\",\"message\":{\"model\":\"test\",\"usage\":{\"input_tokens\":12,\"output_tokens\":2}}}\r\n\r\n";
    const END: &str = "data: {\"type\":\"message_delta\",\"usage\":{\"output_tokens\":496}}\n\ndata: {\"type\":\"message_stop\"}\n\n";

    fn gzip_member(payload: &[u8], optional_header: bool) -> (Vec<u8>, Option<usize>) {
        use std::io::Write;

        let flags = if optional_header { 0x1e } else { 0 };
        let mut member = vec![0x1f, 0x8b, 8, flags, 0, 0, 0, 0, 0, 255];
        if optional_header {
            member.extend_from_slice(&3_u16.to_le_bytes());
            member.extend_from_slice(b"xyz");
            member.extend_from_slice(b"fixture.txt\0");
            member.extend_from_slice(b"chunked optional header\0");
        }
        let hcrc_offset = optional_header.then_some(member.len());
        if optional_header {
            let mut crc = flate2::Crc::new();
            crc.update(&member);
            member.extend_from_slice(&(crc.sum() as u16).to_le_bytes());
        }
        let mut encoder =
            flate2::write::DeflateEncoder::new(Vec::new(), flate2::Compression::default());
        encoder.write_all(payload).unwrap();
        member.extend_from_slice(&encoder.finish().unwrap());
        let mut crc = flate2::Crc::new();
        crc.update(payload);
        member.extend_from_slice(&crc.sum().to_le_bytes());
        member.extend_from_slice(&(payload.len() as u32).to_le_bytes());
        (member, hcrc_offset)
    }

    fn gzip_with_pending_empty_block(payload: &[u8]) -> Vec<u8> {
        let comment_len = MAX_GZIP_HEADER_BYTES - 5 - 10 - 1 - 2;
        let mut member = vec![0x1f, 0x8b, 8, 0x12, 0, 0, 0, 0, 0, 255];
        member.extend(std::iter::repeat_n(b'a', comment_len));
        member.push(0);
        let mut header_crc = flate2::Crc::new();
        header_crc.update(&member);
        member.extend_from_slice(&(header_crc.sum() as u16).to_le_bytes());
        assert_eq!(member.len(), MAX_GZIP_HEADER_BYTES - 5);

        // A non-final empty stored block makes internal input progress with zero output.
        member.extend_from_slice(&[0, 0, 0, 0xff, 0xff]);
        let len = u16::try_from(payload.len()).unwrap();
        member.push(1);
        member.extend_from_slice(&len.to_le_bytes());
        member.extend_from_slice(&(!len).to_le_bytes());
        member.extend_from_slice(payload);
        let mut payload_crc = flate2::Crc::new();
        payload_crc.update(payload);
        member.extend_from_slice(&payload_crc.sum().to_le_bytes());
        member.extend_from_slice(&(payload.len() as u32).to_le_bytes());
        member
    }

    #[test]
    fn optional_gzip_header_crc_is_validated_across_byte_chunks() {
        let payload = format!("{OPEN}{END}");
        let (member, hcrc_offset) = gzip_member(payload.as_bytes(), true);
        let mut chunked = EncodedUsageStream::new(Some("gzip"));
        for byte in &member {
            chunked.push(&[*byte]);
        }
        let chunked = chunked.finish(true);
        let mut whole = EncodedUsageStream::new(Some("gzip"));
        whole.push(&member);
        let whole = whole.finish(true);
        assert_eq!(whole.status, StreamStatus::Complete);
        assert_eq!(chunked.status, whole.status);
        assert_eq!(chunked.measurement, whole.measurement);
        assert_eq!(whole.measurement.unwrap().0.output, Some(496));

        let mut corrupt = member;
        corrupt[hcrc_offset.unwrap()] ^= 0x80;
        let mut rejected = EncodedUsageStream::new(Some("gzip"));
        rejected.push(&corrupt);
        let rejected = rejected.finish(true);
        assert_eq!(rejected.status, StreamStatus::DecodeError);
        assert_eq!(rejected.measurement, None);
    }

    #[test]
    fn corrupt_gzip_trailer_and_trailing_junk_keep_observed_measurements() {
        let payload = format!("{OPEN}{END}");
        let (member, _) = gzip_member(payload.as_bytes(), false);
        let mut corrupt_trailer = member.clone();
        let crc_offset = corrupt_trailer.len() - 8;
        corrupt_trailer[crc_offset] ^= 0x01;
        let mut corrupt = EncodedUsageStream::new(Some("gzip"));
        corrupt.push(&corrupt_trailer);
        let corrupt = corrupt.finish(true);
        assert_eq!(corrupt.status, StreamStatus::DecodeError);
        assert_eq!(corrupt.measurement.unwrap().0.output, Some(496));

        let mut with_junk = member;
        with_junk.extend_from_slice(b"junk");
        let mut trailing = EncodedUsageStream::new(Some("gzip"));
        trailing.push(&with_junk);
        let trailing = trailing.finish(true);
        assert_eq!(trailing.status, StreamStatus::DecodeError);
        assert_eq!(trailing.measurement.unwrap().0.input, Some(12));
    }

    #[test]
    fn pending_zero_output_progress_does_not_starve_external_bytes() {
        let payload = format!("{OPEN}{END}");
        let member = gzip_with_pending_empty_block(payload.as_bytes());
        let mut stepped = EncodedUsageStream::new(Some("gzip"));
        let first = stepped.push_step(&member);
        assert_eq!(first.consumed, MAX_GZIP_HEADER_BYTES);
        assert_eq!(first.decoded, 0);
        let second = stepped.push_step(&member[first.consumed..]);
        assert_eq!(second.consumed, 0);
        assert_eq!(second.decoded, 0);
        assert_eq!(second.internal_consumed, 5);
        assert!(second.made_progress());
        stepped.push(&member[first.consumed..]);
        let stepped = stepped.finish(true);
        assert_eq!(stepped.status, StreamStatus::Complete);

        let mut whole = EncodedUsageStream::new(Some("gzip"));
        whole.push(&member);
        let whole = whole.finish(true);
        assert_eq!(whole.status, StreamStatus::Complete);
        let mut fragmented = EncodedUsageStream::new(Some("gzip"));
        for chunk in member.chunks(257) {
            fragmented.push(chunk);
        }
        let fragmented = fragmented.finish(true);
        assert_eq!(fragmented.status, whole.status);
        assert_eq!(fragmented.measurement, whole.measurement);
        assert_eq!(whole.measurement.unwrap().0.output, Some(496));
    }

    #[test]
    fn gzip_survives_byte_chunks_and_requires_a_valid_trailer() {
        use std::io::Write;
        let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
        encoder
            .write_all(format!("{OPEN}{END}").as_bytes())
            .unwrap();
        let compressed = encoder.finish().unwrap();
        let mut collector = EncodedUsageStream::new(Some("gzip"));
        for byte in &compressed {
            collector.push(&[*byte]);
        }
        let result = collector.finish(true);
        assert_eq!(result.status, StreamStatus::Complete);
        assert_eq!(result.measurement.unwrap().0.output, Some(496));
        let mut truncated = EncodedUsageStream::new(Some("gzip"));
        truncated.push(&compressed[..compressed.len() - 4]);
        assert_eq!(truncated.finish(true).status, StreamStatus::DecodeError);
        assert_eq!(
            EncodedUsageStream::new(Some("br")).finish(true).status,
            StreamStatus::UnsupportedEncoding
        );
    }

    #[test]
    fn highly_compressible_gzip_has_a_bounded_decoded_effect_per_step() {
        use std::io::Write;

        let mut decoded = OPEN.as_bytes().to_vec();
        let content = b"data: {\"type\":\"content_block_delta\",\"delta\":{\"text\":\"xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx\"}}\n\n";
        while decoded.len() < 8 * 1024 * 1024 {
            decoded.extend_from_slice(content);
        }
        decoded.extend_from_slice(END.as_bytes());
        let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::best());
        encoder.write_all(&decoded).unwrap();
        let compressed = encoder.finish().unwrap();
        assert!(
            compressed.len() > 4 * 1024 && decoded.len() > 4 * 1024 * 1024,
            "fixture must put megabytes behind at least 4 KiB of encoded input"
        );

        let started = std::time::Instant::now();
        let mut collector = EncodedUsageStream::new(Some("gzip"));
        let mut offset = 0;
        let mut max_decoded = 0;
        let mut first_4k_decoded = 0;
        while offset < compressed.len() || collector.has_pending_work() {
            let available = if offset < 4 * 1024 {
                4 * 1024
            } else {
                compressed.len()
            };
            let step = collector.push_step(&compressed[offset..available]);
            offset += step.consumed;
            if offset <= 4 * 1024 {
                first_4k_decoded += step.decoded;
            }
            max_decoded = max_decoded.max(step.decoded);
            assert!(
                step.decoded <= MAX_GZIP_DECODED_STEP_BYTES,
                "one bounded gzip step decoded {} bytes",
                step.decoded
            );
        }
        assert!(
            first_4k_decoded > 1024 * 1024,
            "the first 4 KiB must exercise megabytes of decoded work, got {first_4k_decoded}"
        );
        let result = collector.finish(true);
        assert_eq!(result.status, StreamStatus::Complete);
        assert_eq!(result.measurement.unwrap().0.output, Some(496));
        eprintln!(
            "high-compression usage parse: encoded={} decoded={} max_step_decoded={} elapsed_us={}",
            compressed.len(),
            decoded.len(),
            max_decoded,
            started.elapsed().as_micros()
        );
    }

    #[test]
    fn every_byte_split_preserves_terminal_usage() {
        let stream = format!("{OPEN}{END}");
        for split in 0..=stream.len() {
            let mut collector = UsageStream::default();
            collector.push(&stream.as_bytes()[..split]);
            collector.push(&stream.as_bytes()[split..]);
            let result = collector.finish(true);
            assert_eq!(result.status, StreamStatus::Complete, "split {split}");
            let tokens = result.measurement.unwrap().0;
            assert_eq!(tokens.input, Some(12));
            assert_eq!(tokens.output, Some(496));
            assert_eq!(tokens.cache_read, None);
        }
    }

    #[test]
    fn output_after_capture_cap_is_retained_without_retaining_content() {
        let mut collector = UsageStream::default();
        collector.push(OPEN.as_bytes());
        let event = format!(
            "data: {{\"type\":\"content_block_delta\",\"delta\":{{\"text\":\"{}\"}}}}\n\n",
            "x".repeat(4096)
        );
        let mut bytes = 0;
        while bytes <= 17 * 1024 * 1024 {
            collector.push(event.as_bytes());
            bytes += event.len();
            assert!(collector.line.is_empty() && collector.data.is_empty());
            assert!(collector.terminal.is_none());
        }
        collector.push(END.as_bytes());
        let result = collector.finish(true);
        assert_eq!(result.status, StreamStatus::Complete);
        assert_eq!(result.measurement.unwrap().0.output, Some(496));
    }

    #[test]
    fn truncation_and_transport_error_are_not_complete() {
        let mut collector = UsageStream::default();
        collector.push(OPEN.as_bytes());
        let result = collector.finish(true);
        assert_eq!(result.status, StreamStatus::Incomplete);
        assert_eq!(result.measurement.unwrap().0.output, None);
        let mut collector = UsageStream::default();
        collector.push(format!("{OPEN}{END}").as_bytes());
        assert_eq!(collector.finish(false).status, StreamStatus::Incomplete);
    }

    #[test]
    fn malformed_and_oversized_events_are_loud() {
        let mut collector = UsageStream::default();
        collector.push(OPEN.as_bytes());
        collector.push(b"data: not-json\n\n");
        assert_eq!(collector.finish(true).status, StreamStatus::Invalid);
        let mut collector = UsageStream::default();
        collector.push(&vec![b'x'; MAX_EVENT_BYTES + 1]);
        assert_eq!(collector.finish(true).status, StreamStatus::EventTooLarge);
    }

    #[test]
    fn multiline_sse_data_is_parsed_as_one_event() {
        let mut collector = UsageStream::default();
        collector.push(b"data: {\"type\":\"message_start\",\n");
        collector.push(b"data: \"message\":{\"usage\":{\"input_tokens\":0}}}\n\n");
        collector.push(END.as_bytes());
        let result = collector.finish(true);
        assert_eq!(result.status, StreamStatus::Complete);
        assert_eq!(result.measurement.unwrap().0.input, Some(0));
    }
}

#[cfg(test)]
mod accounting_tests {
    use super::*;

    #[test]
    fn invalid_numeric_fields_mark_fact_invalid_without_erasing_valid_input() {
        for wrong in ["-1", "12.0", "null", "\"12\"", "true"] {
            let mut stream = UsageStream::default();
            stream.push(format!("data: {{\"type\":\"message_start\",\"message\":{{\"usage\":{{\"input_tokens\":8,\"cache_read_input_tokens\":{wrong}}}}}}}\n\n").as_bytes());
            let fact = stream
                .finish(true)
                .into_fact(1, None, 2, "unknown".into(), None);
            assert_eq!(fact.terminal_status.as_deref(), Some("invalid"));
            assert_eq!(fact.tokens.input, Some(8));
            assert_eq!(fact.tokens.cache_read, None);
        }
    }

    #[test]
    fn interrupted_input_is_written_and_output_remains_absent() {
        let mut stream = UsageStream::default();
        stream.push(b"data: {\"type\":\"message_start\",\"message\":{\"usage\":{\"input_tokens\":8,\"output_tokens\":2}}}\n\n");
        let fact = stream
            .finish(false)
            .into_fact(1, None, 2, "unknown".into(), None);
        assert_eq!(fact.terminal_status.as_deref(), Some("incomplete"));
        assert_eq!(fact.tokens.input, Some(8));
        assert_eq!(fact.tokens.output, None);
    }

    #[test]
    fn terminal_status_words_are_pinned() {
        let expected = [
            "completed",
            "incomplete",
            "invalid",
            "event_too_large",
            "decode_error",
            "unsupported_encoding",
        ];
        assert_eq!(
            [
                StreamStatus::Complete,
                StreamStatus::Incomplete,
                StreamStatus::Invalid,
                StreamStatus::EventTooLarge,
                StreamStatus::DecodeError,
                StreamStatus::UnsupportedEncoding
            ]
            .map(StreamStatus::as_str),
            expected
        );
        assert_eq!(TERMINAL_STATUSES, expected);
    }
}

#[cfg(test)]
mod input_work_tests {
    use super::*;

    #[test]
    fn empty_deflate_blocks_cannot_scan_unbounded_input_in_one_step() {
        let mut wire = vec![0x1f, 0x8b, 8, 0, 0, 0, 0, 0, 0, 255];
        for _ in 0..100_000 {
            wire.extend_from_slice(&[0, 0, 0, 255, 255]);
        }
        wire.extend_from_slice(&[1, 0, 0, 255, 255]);
        wire.extend_from_slice(&[0; 8]);
        let mut collector = EncodedUsageStream::new(Some("gzip"));
        let mut offset = 0;
        let mut zero_output_steps = 0;
        while offset < wire.len() || collector.has_pending_work() {
            let step = collector.push_step(&wire[offset..]);
            assert!(step.consumed <= IDENTITY_INPUT_STEP_BYTES);
            assert!(step.internal_consumed <= IDENTITY_INPUT_STEP_BYTES);
            assert!(step.decoded <= MAX_GZIP_DECODED_STEP_BYTES);
            assert!(step.made_progress());
            if step.decoded == 0 {
                zero_output_steps += 1;
            }
            offset += step.consumed;
        }
        assert!(zero_output_steps > 4);
        let result = collector.finish(true);
        assert_eq!(result.status, StreamStatus::Incomplete);
        assert!(result.measurement.is_none());
    }
}
