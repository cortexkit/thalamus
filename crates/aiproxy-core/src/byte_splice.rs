//! Byte-span surgery on the ORIGINAL request bytes — the cache-preserving splice.
//!
//! The value leg replaces the compacted message PREFIX with a short summary while
//! keeping everything else (tools, system, every top-level field, and the verbatim
//! tail messages) EXACTLY as Claude Code sent it. Prompt caching keys on a byte
//! prefix, so any drift in the un-compacted bytes busts the cache — which is why
//! this edits ONLY the `messages` array's prefix span and copies every other byte
//! verbatim, rather than re-serializing the request from a parsed value.
//!
//! Two pieces:
//!   - [`locate_messages`]: a JSON byte scanner (string/escape aware) that finds
//!     the top-level `messages` array span and each element's byte offsets. It
//!     REJECTS a duplicate top-level `messages` key (an ambiguous splice target).
//!   - [`splice_messages_prefix_parts`]: the structural join — replace elements
//!     `[0, boundary)` with an interleaved prefix (rendered summaries plus verbatim
//!     copies of covered elements, e.g. a relocated mid-array system message),
//!     keeping the tail elements' bytes AND their separators verbatim, and every byte
//!     outside the array verbatim.
//!
//! The summary is rendered by [`render_summary`] — a minimal deterministic
//! renderer for the text-only summary shape (same CK summary → same bytes every
//! pass, the determinism invariant that keeps the frozen prefix cache-warm across
//! defer passes). It does NOT reproduce llm-runner's renderer; it only needs valid
//! Anthropic JSON that is byte-stable.

use serde_json::Value;

/// A byte span `[start, end)` of a value inside the original body.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Span {
    pub start: usize,
    pub end: usize,
}

/// The located `messages` array: the bracket offsets plus each element's span.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LocatedMessages {
    /// Byte offset of the `[` opening the array value.
    pub open: usize,
    /// Byte offset of the matching `]`.
    pub close: usize,
    /// Each element's byte span, in array order.
    pub elements: Vec<Span>,
}

/// A failure locating or splicing the messages array.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SpliceError {
    /// The body is not a JSON object / ended unexpectedly / was malformed where it
    /// mattered for the splice.
    Malformed(String),
    /// No top-level `messages` key.
    NoMessages,
    /// More than one top-level `messages` key (ambiguous splice target).
    DuplicateMessages,
    /// The top-level `messages` value is not an array.
    MessagesNotArray,
    /// The boundary index is out of range for the located elements.
    BoundaryOutOfRange { boundary: usize, len: usize },
    /// A boundary of 0 (nothing compacted) was given with a non-empty summary.
    NonEmptySummaryAtZeroBoundary,
    /// A summary message was not the constrained text-only shape.
    UnsupportedSummaryShape(String),
}

/// The role of a rendered summary message. System is never a summary (system is
/// not submitted to the transform), so only user/assistant are valid.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SummaryRole {
    User,
    Assistant,
}

impl SummaryRole {
    fn wire(self) -> &'static str {
        match self {
            SummaryRole::User => "user",
            SummaryRole::Assistant => "assistant",
        }
    }
}

/// A summary message to render into the compacted prefix: a role plus one or more
/// text blocks. This is the ONLY shape the local renderer supports — the phase-4
/// code maps MC's synthetic summary CkMessages onto it, failing loud if a summary
/// block is not plain text (see [`SpliceError::UnsupportedSummaryShape`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SummaryMessage {
    pub role: SummaryRole,
    pub text_blocks: Vec<String>,
}

/// Render one summary message to deterministic Anthropic wire JSON:
/// `{"role":"<role>","content":[{"type":"text","text":<escaped>},...]}`.
///
/// Fixed key order, manual byte assembly, `serde_json` used ONLY to escape the
/// text strings — so the output is byte-identical for the same input every time
/// (no `serde_json::Value` map-ordering nondeterminism).
pub fn render_summary(msg: &SummaryMessage) -> Vec<u8> {
    let mut out = Vec::new();
    out.extend_from_slice(b"{\"role\":\"");
    out.extend_from_slice(msg.role.wire().as_bytes());
    out.extend_from_slice(b"\",\"content\":[");
    for (i, text) in msg.text_blocks.iter().enumerate() {
        if i > 0 {
            out.push(b',');
        }
        out.extend_from_slice(b"{\"type\":\"text\",\"text\":");
        // serde_json escapes the string into a valid JSON string literal (quotes
        // included) — the one place we defer to serde, for correct escaping.
        let escaped = serde_json::to_string(text).expect("string never fails to serialize");
        out.extend_from_slice(escaped.as_bytes());
        out.push(b'}');
    }
    out.extend_from_slice(b"]}");
    out
}

/// One element of the rewritten compacted prefix. The prefix is no longer a flat
/// list of rendered summaries: when a fold covers a mid-array system message,
/// magic-context preserves it (its bytes are CC's, not ours), so the prefix
/// interleaves locally-rendered synthetic summaries with the covered system's
/// VERBATIM original bytes — e.g. `[Rendered(m0), Verbatim(system), Rendered(m1)]`.
#[derive(Debug, Clone, Copy)]
pub enum PrefixPart<'a> {
    /// A locally-rendered synthetic summary message (m0 / m1).
    Rendered(&'a SummaryMessage),
    /// A verbatim copy of an original element's bytes, referenced by its index into
    /// `LocatedMessages::elements`. Used for a covered system message relocated into
    /// the prefix: its bytes stay byte-identical to CC's original (we do not own or
    /// re-render them). The index MUST be within the compacted region `[0, boundary)`.
    Verbatim(usize),
}

/// Render the prefix parts joined by commas. `Rendered` parts render deterministically
/// via [`render_summary`]; `Verbatim(i)` copies `located.elements[i]`'s bytes from
/// `body` byte-for-byte.
fn render_prefix_parts(body: &[u8], located: &LocatedMessages, parts: &[PrefixPart]) -> Vec<u8> {
    let mut out = Vec::new();
    for (i, p) in parts.iter().enumerate() {
        if i > 0 {
            out.push(b',');
        }
        match p {
            PrefixPart::Rendered(m) => out.extend_from_slice(&render_summary(m)),
            PrefixPart::Verbatim(idx) => {
                let span = located.elements[*idx];
                out.extend_from_slice(&body[span.start..span.end]);
            }
        }
    }
    out
}

/// Locate the top-level `messages` array in a request body. Scans with explicit
/// string/escape state so brackets/quotes inside string values never confuse the
/// structure, and rejects a duplicate top-level `messages` key.
pub fn locate_messages(body: &[u8]) -> Result<LocatedMessages, SpliceError> {
    let mut s = Scanner::new(body);
    s.skip_ws();
    s.expect(b'{')?;

    let mut messages_value_start: Option<usize> = None;
    loop {
        s.skip_ws();
        match s.peek() {
            // End of the top-level object; scanning done (pos is not read after).
            Some(b'}') => break,
            Some(b'"') => {}
            Some(other) => {
                return Err(SpliceError::Malformed(format!(
                    "expected object key or '}}', got {:?} at {}",
                    other as char, s.pos
                )))
            }
            None => return Err(SpliceError::Malformed("unexpected end in object".into())),
        }
        let key = s.read_string_content()?;
        s.skip_ws();
        s.expect(b':')?;
        s.skip_ws();
        let value_start = s.pos;
        if key == "messages" {
            if messages_value_start.is_some() {
                return Err(SpliceError::DuplicateMessages);
            }
            messages_value_start = Some(value_start);
        }
        s.skip_value()?;
        s.skip_ws();
        match s.peek() {
            Some(b',') => {
                s.pos += 1;
            }
            // End of the top-level object; scanning done (pos is not read after).
            Some(b'}') => break,
            other => {
                return Err(SpliceError::Malformed(format!(
                    "expected ',' or '}}' after value, got {other:?} at {}",
                    s.pos
                )))
            }
        }
    }

    let open = messages_value_start.ok_or(SpliceError::NoMessages)?;
    if body.get(open) != Some(&b'[') {
        return Err(SpliceError::MessagesNotArray);
    }

    // Re-scan the array to record element spans.
    let mut arr = Scanner::new(body);
    arr.pos = open + 1;
    let mut elements = Vec::new();
    loop {
        arr.skip_ws();
        match arr.peek() {
            Some(b']') => {
                let close = arr.pos;
                return Ok(LocatedMessages {
                    open,
                    close,
                    elements,
                });
            }
            None => return Err(SpliceError::Malformed("unterminated messages array".into())),
            _ => {}
        }
        let start = arr.pos;
        arr.skip_value()?;
        elements.push(Span {
            start,
            end: arr.pos,
        });
        arr.skip_ws();
        match arr.peek() {
            Some(b',') => arr.pos += 1,
            Some(b']') => {}
            other => {
                return Err(SpliceError::Malformed(format!(
                    "expected ',' or ']' in array, got {other:?} at {}",
                    arr.pos
                )))
            }
        }
    }
}

/// Splice the summary into the messages array's prefix.
///
/// `boundary` is the number of leading wire messages that were COMPACTED (elements
/// `[0, boundary)` are replaced by `summary`; `[boundary, len)` pass through
/// verbatim). The structural cases (Oracle) avoid unconditional commas:
/// - `boundary == 0`: nothing compacted; the summary MUST be empty; return the
///   original body unchanged.
/// - `boundary == len`: whole array compacted; no tail.
/// - `0 < boundary < len`, non-empty summary: keep the tail's leading separator by
///   slicing from the last compacted element's end to the close bracket.
/// - `0 < boundary < len`, empty summary: drop the prefix, keep the tail with no
///   leading comma.
/// Splice an interleaved prefix (rendered summaries + verbatim relocated elements)
/// into the messages array's compacted region.
///
/// Generalizes [`splice_messages_prefix`]: instead of a flat summary list, `parts`
/// may interleave [`PrefixPart::Rendered`] synthetics with [`PrefixPart::Verbatim`]
/// copies of covered elements (a covered mid-array system relocated into the
/// prefix). `boundary` is the number of leading wire messages COMPACTED (elements
/// `[0, boundary)` are replaced by `parts`; `[boundary, len)` pass through verbatim).
/// The structural cases avoid unconditional commas exactly as before:
/// - `boundary == 0`: nothing compacted; `parts` MUST be empty; body unchanged.
/// - `boundary == len`: whole array compacted; no tail.
/// - `0 < boundary < len`, non-empty `parts`: keep the tail's leading separator by
///   slicing from the last compacted element's end to the close bracket.
/// - `0 < boundary < len`, empty `parts`: drop the prefix, keep the tail with no
///   leading comma.
///
/// Every `Verbatim(idx)` MUST reference a COMPACTED element (`idx < boundary`) — a
/// verbatim reference into the tail would duplicate a passed-through element.
pub fn splice_messages_prefix_parts(
    body: &[u8],
    located: &LocatedMessages,
    boundary: usize,
    parts: &[PrefixPart],
) -> Result<Vec<u8>, SpliceError> {
    let len = located.elements.len();
    if boundary > len {
        return Err(SpliceError::BoundaryOutOfRange { boundary, len });
    }

    // Validate each part up front: a Rendered summary needs >=1 text block (an empty
    // content array is malformed), and a Verbatim ref must point INTO the compacted
    // region (a tail ref would duplicate a passed-through element).
    for p in parts {
        match p {
            PrefixPart::Rendered(m) if m.text_blocks.is_empty() => {
                return Err(SpliceError::UnsupportedSummaryShape(
                    "summary message has no text blocks".into(),
                ));
            }
            PrefixPart::Verbatim(idx) if *idx >= boundary => {
                return Err(SpliceError::Malformed(format!(
                    "verbatim prefix part index {idx} is not in the compacted region [0,{boundary})"
                )));
            }
            _ => {}
        }
    }

    if boundary == 0 {
        if !parts.is_empty() {
            return Err(SpliceError::NonEmptySummaryAtZeroBoundary);
        }
        return Ok(body.to_vec());
    }

    let prefix_bytes = render_prefix_parts(body, located, parts);
    let open = located.open;
    let close = located.close;
    let mut out = Vec::with_capacity(body.len() + prefix_bytes.len());

    // Everything up to and including the opening `[`.
    out.extend_from_slice(&body[..=open]);

    if boundary == len {
        // Whole array compacted: [ prefix ]
        out.extend_from_slice(&prefix_bytes);
    } else if parts.is_empty() {
        // Drop the prefix, keep the tail verbatim (no leading comma).
        let tail_start = located.elements[boundary].start;
        out.extend_from_slice(&body[tail_start..close]);
    } else {
        // [ prefix <original-separator><tail...> ]
        out.extend_from_slice(&prefix_bytes);
        let prefix_end = located.elements[boundary - 1].end;
        // body[prefix_end..close] begins with the original `,` before the tail.
        out.extend_from_slice(&body[prefix_end..close]);
    }

    // The closing `]` and everything after it (system, tools, other top-level).
    out.extend_from_slice(&body[close..]);
    Ok(out)
}

/// The verbatim-tail tripwire (pure): the tail MC returned must match the original
/// tail. Compares content fingerprints (marker-insensitive, from [`crate::mid`]) —
/// phase 4 fingerprints the decoded original tail and MC's returned tail and calls
/// this before splicing. `true` = safe to splice; `false` = MC modified the tail
/// (a v1 violation) → the caller degrades loud, never splices.
pub fn tail_is_verbatim(original_tail_fps: &[String], returned_tail_fps: &[String]) -> bool {
    original_tail_fps == returned_tail_fps
}

/// A minimal JSON byte scanner: skips values with correct string/escape handling.
struct Scanner<'a> {
    bytes: &'a [u8],
    pos: usize,
}

impl<'a> Scanner<'a> {
    fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, pos: 0 }
    }

    fn peek(&self) -> Option<u8> {
        self.bytes.get(self.pos).copied()
    }

    fn skip_ws(&mut self) {
        while let Some(b) = self.peek() {
            if b == b' ' || b == b'\t' || b == b'\n' || b == b'\r' {
                self.pos += 1;
            } else {
                break;
            }
        }
    }

    fn expect(&mut self, b: u8) -> Result<(), SpliceError> {
        if self.peek() == Some(b) {
            self.pos += 1;
            Ok(())
        } else {
            Err(SpliceError::Malformed(format!(
                "expected {:?} at {}, got {:?}",
                b as char,
                self.pos,
                self.peek().map(|c| c as char)
            )))
        }
    }

    /// Read a `"..."` string, returning its decoded-enough content for key
    /// comparison. Only handles the escapes needed to compare against ASCII keys
    /// like `messages` (`\"`, `\\`, and `\uXXXX` — none of which appear in the
    /// keys we match, so an escaped key simply won't equal "messages", which is
    /// correct: a key literally named `messages` is unescaped in practice).
    fn read_string_content(&mut self) -> Result<String, SpliceError> {
        self.expect(b'"')?;
        let mut s = String::new();
        loop {
            match self.peek() {
                None => return Err(SpliceError::Malformed("unterminated string".into())),
                Some(b'\\') => {
                    // Preserve the escape literally (keeps key comparison honest:
                    // an escaped key never equals the plain ASCII key we match).
                    s.push('\\');
                    self.pos += 1;
                    if let Some(c) = self.peek() {
                        s.push(c as char);
                        self.pos += 1;
                    }
                }
                Some(b'"') => {
                    self.pos += 1;
                    return Ok(s);
                }
                Some(c) => {
                    s.push(c as char);
                    self.pos += 1;
                }
            }
        }
    }

    /// Skip one string value (`"..."`) without decoding it.
    fn skip_string(&mut self) -> Result<(), SpliceError> {
        self.expect(b'"')?;
        loop {
            match self.peek() {
                None => return Err(SpliceError::Malformed("unterminated string".into())),
                Some(b'\\') => self.pos += 2, // skip the backslash AND the escaped byte
                Some(b'"') => {
                    self.pos += 1;
                    return Ok(());
                }
                Some(_) => self.pos += 1,
            }
        }
    }

    /// Skip one JSON value starting at the current position (after skip_ws).
    fn skip_value(&mut self) -> Result<(), SpliceError> {
        self.skip_ws();
        match self.peek() {
            Some(b'"') => self.skip_string(),
            Some(b'{') => self.skip_container(b'{', b'}'),
            Some(b'[') => self.skip_container(b'[', b']'),
            Some(_) => self.skip_scalar(),
            None => Err(SpliceError::Malformed(
                "unexpected end where a value was expected".into(),
            )),
        }
    }

    /// Skip a `{...}` or `[...]` container, respecting nested strings and depth.
    fn skip_container(&mut self, open: u8, close: u8) -> Result<(), SpliceError> {
        self.expect(open)?;
        let mut depth = 1usize;
        while depth > 0 {
            match self.peek() {
                None => return Err(SpliceError::Malformed("unterminated container".into())),
                Some(b'"') => self.skip_string()?,
                Some(c) if c == open => {
                    depth += 1;
                    self.pos += 1;
                }
                Some(c) if c == close => {
                    depth -= 1;
                    self.pos += 1;
                }
                Some(_) => self.pos += 1,
            }
        }
        Ok(())
    }

    /// Skip a scalar (number/true/false/null): read until a structural delimiter or
    /// whitespace. Scalars contain no strings or brackets, so this is safe.
    fn skip_scalar(&mut self) -> Result<(), SpliceError> {
        let start = self.pos;
        while let Some(b) = self.peek() {
            if matches!(b, b',' | b'}' | b']' | b' ' | b'\t' | b'\n' | b'\r') {
                break;
            }
            self.pos += 1;
        }
        if self.pos == start {
            return Err(SpliceError::Malformed(format!(
                "empty scalar at {}",
                self.pos
            )));
        }
        Ok(())
    }
}

/// Parse a request body into a Value (for the phase-4 identity/decode paths).
/// Kept here so the byte-splice module is the one place that knows the body shape.
pub fn parse_body(body: &[u8]) -> Result<Value, SpliceError> {
    serde_json::from_slice(body).map_err(|e| SpliceError::Malformed(e.to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn user(text: &str) -> SummaryMessage {
        SummaryMessage {
            role: SummaryRole::User,
            text_blocks: vec![text.to_string()],
        }
    }

    fn locate(body: &str) -> LocatedMessages {
        locate_messages(body.as_bytes()).unwrap()
    }

    /// Test helper: splice a flat rendered-summary prefix (the common case). Production
    /// builds `PrefixPart` lists directly via `splice_messages_prefix_parts`; this keeps
    /// the summary-only tests readable.
    fn splice_messages_prefix(
        body: &[u8],
        located: &LocatedMessages,
        boundary: usize,
        summary: &[SummaryMessage],
    ) -> Result<Vec<u8>, SpliceError> {
        let parts: Vec<PrefixPart> = summary.iter().map(PrefixPart::Rendered).collect();
        splice_messages_prefix_parts(body, located, boundary, &parts)
    }

    #[test]
    fn renders_summary_deterministically() {
        let m = user("hello");
        let a = render_summary(&m);
        let b = render_summary(&m);
        assert_eq!(a, b);
        assert_eq!(
            a,
            br#"{"role":"user","content":[{"type":"text","text":"hello"}]}"#.to_vec()
        );
    }

    #[test]
    fn render_escapes_special_characters() {
        let m = user("quote\"and\nnewline");
        let rendered = String::from_utf8(render_summary(&m)).unwrap();
        // Valid JSON round-trips.
        let v: Value = serde_json::from_str(&rendered).unwrap();
        assert_eq!(v["content"][0]["text"], "quote\"and\nnewline");
    }

    #[test]
    fn locate_simple() {
        let l = locate(r#"{"model":"m","messages":[{"role":"user"}],"system":"s"}"#);
        assert_eq!(l.elements.len(), 1);
        // The element is the object.
        let body = r#"{"model":"m","messages":[{"role":"user"}],"system":"s"}"#;
        let e = l.elements[0];
        assert_eq!(&body.as_bytes()[e.start..e.end], br#"{"role":"user"}"#);
    }

    #[test]
    fn locate_rejects_duplicate_messages() {
        let err = locate_messages(br#"{"messages":[],"messages":[]}"#).unwrap_err();
        assert_eq!(err, SpliceError::DuplicateMessages);
    }

    #[test]
    fn locate_no_messages() {
        assert_eq!(
            locate_messages(br#"{"model":"m"}"#).unwrap_err(),
            SpliceError::NoMessages
        );
    }

    #[test]
    fn locate_treats_escaped_messages_key_as_absent_fail_safe() {
        // A JSON-escaped key like {"mess\u0061ges":[...]} is valid JSON that serde
        // would read as `messages`, but the byte scanner compares keys literally and
        // will not match it. That is fail-SAFE, not corrupting: the key is treated as
        // absent → NoMessages → the caller degrades to forwarding the raw request,
        // never a mis-located splice. Real Claude Code never escapes this key; this
        // pins the safe degrade rather than adding escape-decoding the wire never needs.
        let escaped = br#"{"mess\u0061ges":[{"role":"user"}],"system":"s"}"#;
        assert_eq!(
            locate_messages(escaped).unwrap_err(),
            SpliceError::NoMessages
        );
    }

    #[test]
    fn locate_survives_brackets_and_quotes_inside_strings() {
        // A message whose text contains ], }, ", and escaped quotes must not fool
        // the scanner.
        let body = r#"{"messages":[{"role":"user","content":"a]b}c\"d[e{f"}],"tools":[]}"#;
        let l = locate(body);
        assert_eq!(l.elements.len(), 1);
        let e = l.elements[0];
        assert_eq!(
            &body.as_bytes()[e.start..e.end],
            br#"{"role":"user","content":"a]b}c\"d[e{f"}"#
        );
    }

    #[test]
    fn locate_survives_escaped_messages_looking_key() {
        // A string VALUE that looks like a key, and an escaped key, must not be
        // matched as the messages array.
        let body = r#"{"note":"\"messages\":[fake]","messages":[{"role":"user"}]}"#;
        let l = locate(body);
        assert_eq!(l.elements.len(), 1);
    }

    #[test]
    fn locate_empty_array() {
        let l = locate(r#"{"messages":[]}"#);
        assert_eq!(l.elements.len(), 0);
    }

    #[test]
    fn splice_middle_keeps_tail_and_top_level_verbatim() {
        let body =
            r#"{"model":"m","messages":[{"i":0},{"i":1},{"i":2}],"system":"s","tools":[1,2]}"#;
        let l = locate(body);
        // Compact [0,2) -> a summary; keep {"i":2} verbatim.
        let out = splice_messages_prefix(body.as_bytes(), &l, 2, &[user("SUMMARY")]).unwrap();
        let out_s = String::from_utf8(out).unwrap();
        assert_eq!(
            out_s,
            r#"{"model":"m","messages":[{"role":"user","content":[{"type":"text","text":"SUMMARY"}]},{"i":2}],"system":"s","tools":[1,2]}"#
        );
        // Valid JSON.
        let _: Value = serde_json::from_str(&out_s).unwrap();
    }

    #[test]
    fn splice_whole_array() {
        let body = r#"{"messages":[{"i":0},{"i":1}],"system":"s"}"#;
        let l = locate(body);
        let out = splice_messages_prefix(body.as_bytes(), &l, 2, &[user("ALL")]).unwrap();
        assert_eq!(
            String::from_utf8(out).unwrap(),
            r#"{"messages":[{"role":"user","content":[{"type":"text","text":"ALL"}]}],"system":"s"}"#
        );
    }

    #[test]
    fn splice_boundary_zero_returns_original() {
        let body = r#"{"messages":[{"i":0}]}"#;
        let l = locate(body);
        let out = splice_messages_prefix(body.as_bytes(), &l, 0, &[]).unwrap();
        assert_eq!(out, body.as_bytes());
    }

    #[test]
    fn splice_boundary_zero_with_summary_is_rejected() {
        let body = r#"{"messages":[{"i":0}]}"#;
        let l = locate(body);
        let err = splice_messages_prefix(body.as_bytes(), &l, 0, &[user("x")]).unwrap_err();
        assert_eq!(err, SpliceError::NonEmptySummaryAtZeroBoundary);
    }

    #[test]
    fn splice_empty_summary_drops_prefix_keeps_tail() {
        let body = r#"{"messages":[{"i":0},{"i":1},{"i":2}]}"#;
        let l = locate(body);
        let out = splice_messages_prefix(body.as_bytes(), &l, 2, &[]).unwrap();
        assert_eq!(String::from_utf8(out).unwrap(), r#"{"messages":[{"i":2}]}"#);
    }

    #[test]
    fn splice_multi_summary_messages() {
        let body = r#"{"messages":[{"i":0},{"i":1}]}"#;
        let l = locate(body);
        let out =
            splice_messages_prefix(body.as_bytes(), &l, 1, &[user("m0"), user("m1")]).unwrap();
        let out_s = String::from_utf8(out).unwrap();
        let v: Value = serde_json::from_str(&out_s).unwrap();
        assert_eq!(v["messages"].as_array().unwrap().len(), 3); // m0, m1, {"i":1}
        assert_eq!(v["messages"][2]["i"], 1);
    }

    #[test]
    fn splice_boundary_out_of_range() {
        let body = r#"{"messages":[{"i":0}]}"#;
        let l = locate(body);
        let err = splice_messages_prefix(body.as_bytes(), &l, 5, &[user("x")]).unwrap_err();
        assert_eq!(
            err,
            SpliceError::BoundaryOutOfRange {
                boundary: 5,
                len: 1
            }
        );
    }

    #[test]
    fn splice_interleaves_verbatim_between_rendered() {
        // [m0, Verbatim(elem 1), m1] spliced over a 3-element compacted region; the
        // verbatim element's bytes are copied EXACTLY, commas are correct, and the tail
        // (element 3) passes through with its original separator.
        let body = r#"{"messages":[{"i":0},{"sys":"keep","k":[1,2]},{"i":2},{"i":3}],"system":"s"}"#;
        let l = locate(body);
        let parts = [
            PrefixPart::Rendered(&user("m0")),
            PrefixPart::Verbatim(1),
            PrefixPart::Rendered(&user("m1")),
        ];
        let out = splice_messages_prefix_parts(body.as_bytes(), &l, 3, &parts).unwrap();
        let out_s = String::from_utf8(out).unwrap();
        let v: Value = serde_json::from_str(&out_s).expect("valid JSON");
        let msgs = v["messages"].as_array().unwrap();
        assert_eq!(msgs.len(), 4, "m0, verbatim, m1, tail(i:3)");
        assert_eq!(msgs[0]["content"][0]["text"], "m0");
        assert_eq!(msgs[1]["sys"], "keep");
        assert_eq!(msgs[1]["k"], serde_json::json!([1, 2]), "verbatim bytes preserved");
        assert_eq!(msgs[2]["content"][0]["text"], "m1");
        assert_eq!(msgs[3]["i"], 3, "tail verbatim");
        assert_eq!(v["system"], "s");
    }

    #[test]
    fn splice_verbatim_only_prefix_whole_array_compacted() {
        // Verbatim-only prefix (no rendered parts) over the WHOLE array: no tail, no
        // trailing/leading comma.
        let body = r#"{"messages":[{"a":1},{"b":2}]}"#;
        let l = locate(body);
        let parts = [PrefixPart::Verbatim(0)];
        let out = splice_messages_prefix_parts(body.as_bytes(), &l, 2, &parts).unwrap();
        let v: Value = serde_json::from_str(&String::from_utf8(out).unwrap()).unwrap();
        assert_eq!(v["messages"].as_array().unwrap().len(), 1);
        assert_eq!(v["messages"][0]["a"], 1);
    }

    #[test]
    fn splice_multiple_verbatim_systems_contiguous() {
        // Two covered systems preserved in order between m0 and m1.
        let body = r#"{"messages":[{"u":0},{"s":"A"},{"s":"B"},{"t":3}]}"#;
        let l = locate(body);
        let parts = [
            PrefixPart::Rendered(&user("m0")),
            PrefixPart::Verbatim(1),
            PrefixPart::Verbatim(2),
            PrefixPart::Rendered(&user("m1")),
        ];
        let out = splice_messages_prefix_parts(body.as_bytes(), &l, 3, &parts).unwrap();
        let v: Value = serde_json::from_str(&String::from_utf8(out).unwrap()).unwrap();
        let msgs = v["messages"].as_array().unwrap();
        assert_eq!(msgs.len(), 5, "m0, sA, sB, m1, tail");
        assert_eq!(msgs[1]["s"], "A");
        assert_eq!(msgs[2]["s"], "B");
        assert_eq!(msgs[4]["t"], 3);
    }

    #[test]
    fn splice_verbatim_into_tail_is_rejected() {
        // A Verbatim ref pointing at a TAIL element (>= boundary) would duplicate a
        // passed-through message — must be rejected, not silently emitted.
        let body = r#"{"messages":[{"i":0},{"i":1},{"i":2}]}"#;
        let l = locate(body);
        let parts = [PrefixPart::Rendered(&user("m0")), PrefixPart::Verbatim(2)];
        let err = splice_messages_prefix_parts(body.as_bytes(), &l, 1, &parts).unwrap_err();
        assert!(matches!(err, SpliceError::Malformed(_)), "got {err:?}");
    }

    #[test]
    fn tail_verbatim_tripwire() {
        let orig = vec!["fp_a".to_string(), "fp_b".to_string()];
        assert!(tail_is_verbatim(&orig, &orig.clone()));
        assert!(!tail_is_verbatim(
            &orig,
            &["fp_a".to_string(), "fp_MODIFIED".to_string()]
        ));
    }

    #[test]
    fn locate_tolerates_whitespace() {
        // Pretty-printed JSON (spaces/newlines between tokens) must still locate.
        let body = "{\n  \"model\": \"m\",\n  \"messages\": [\n    { \"i\": 0 },\n    { \"i\": 1 }\n  ]\n}";
        let l = locate(body);
        assert_eq!(l.elements.len(), 2);
    }

    #[test]
    fn splice_preserves_top_level_after_messages_verbatim() {
        // Fields AFTER the messages array (system, tools, metadata) must be
        // byte-identical, including their exact separators and formatting.
        let body = r#"{"messages":[{"i":0},{"i":1}],"system":[{"type":"text","text":"S","cache_control":{"type":"ephemeral"}}],"tools":[{"name":"t"}],"metadata":{"x":1}}"#;
        let l = locate(body);
        let out = splice_messages_prefix(body.as_bytes(), &l, 1, &[user("s")]).unwrap();
        let out_s = String::from_utf8(out).unwrap();
        let after = r#","system":[{"type":"text","text":"S","cache_control":{"type":"ephemeral"}}],"tools":[{"name":"t"}],"metadata":{"x":1}}"#;
        assert!(
            out_s.ends_with(after),
            "top-level after messages must be verbatim: {out_s}"
        );
    }

    #[test]
    fn repeated_identical_tail_messages_splice_correctly() {
        // Two identical tail objects — the byte-splice keeps both (it operates on
        // positions/spans, not content identity).
        let body = r#"{"messages":[{"i":0},{"same":1},{"same":1}]}"#;
        let l = locate(body);
        let out = splice_messages_prefix(body.as_bytes(), &l, 1, &[user("s")]).unwrap();
        let v: Value = serde_json::from_str(&String::from_utf8(out).unwrap()).unwrap();
        let msgs = v["messages"].as_array().unwrap();
        assert_eq!(msgs.len(), 3); // summary + 2 identical tail
        assert_eq!(msgs[1]["same"], 1);
        assert_eq!(msgs[2]["same"], 1);
    }

    #[test]
    fn tail_bytes_are_byte_identical_after_splice() {
        // The exact tail element bytes (including a nested array with brackets in a
        // string) must survive verbatim.
        let body = r#"{"messages":[{"i":0},{"role":"user","content":[{"type":"tool_result","x":"]}["}]}],"tools":[]}"#;
        let l = locate(body);
        let tail_span = l.elements[1];
        let tail_bytes = &body.as_bytes()[tail_span.start..tail_span.end];
        let out = splice_messages_prefix(body.as_bytes(), &l, 1, &[user("s")]).unwrap();
        let out_s = String::from_utf8(out).unwrap();
        // The verbatim tail bytes appear intact in the output.
        assert!(out_s.contains(std::str::from_utf8(tail_bytes).unwrap()));
    }
}
