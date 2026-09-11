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

enum UsageDecoder {
    Identity(UsageStream),
    Gzip(Box<flate2::write::GzDecoder<UsageStream>>),
    Unsupported,
}

impl EncodedUsageStream {
    pub fn new(encoding: Option<&str>) -> Self {
        let decoder = match encoding.map(str::trim) {
            None | Some("") => UsageDecoder::Identity(UsageStream::default()),
            Some(value) if value.eq_ignore_ascii_case("identity") => {
                UsageDecoder::Identity(UsageStream::default())
            }
            Some(value) if value.eq_ignore_ascii_case("gzip") => UsageDecoder::Gzip(Box::new(
                flate2::write::GzDecoder::new(UsageStream::default()),
            )),
            Some(_) => UsageDecoder::Unsupported,
        };
        Self {
            decoder,
            failed: false,
        }
    }

    pub fn push(&mut self, bytes: &[u8]) {
        use std::io::Write;
        if self.failed {
            return;
        }
        match &mut self.decoder {
            UsageDecoder::Identity(collector) => collector.push(bytes),
            UsageDecoder::Gzip(decoder) => {
                if decoder.write_all(bytes).is_err() {
                    self.failed = true;
                }
            }
            UsageDecoder::Unsupported => {}
        }
    }

    pub fn finish(mut self, clean_eof: bool) -> StreamUsage {
        match self.decoder {
            UsageDecoder::Identity(collector) => collector.finish(clean_eof),
            UsageDecoder::Gzip(ref mut decoder) => {
                if decoder.try_finish().is_err() {
                    self.failed = true;
                }
                let mut result = std::mem::take(decoder.get_mut()).finish(clean_eof);
                if self.failed {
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
