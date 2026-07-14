//! Byte-preserving replacement of an intercepted request's top-level `messages` array.
//!
//! U0 renders Magic Context's complete CK output into raw Anthropic message objects,
//! but the surrounding Claude Code request remains harness-owned. This module replaces
//! exactly the `messages` value while preserving every other byte, including unknown
//! fields, number spellings, tools, and the enforcement-sensitive system prefix.

use serde_json::value::RawValue;

/// A structural failure that makes whole-array replacement unsafe.
#[derive(Debug, PartialEq, Eq)]
pub enum MessageArrayError {
    NoMessages,
    DuplicateMessages,
    MessagesNotArray,
    Malformed(String),
}

impl std::fmt::Display for MessageArrayError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NoMessages => formatter.write_str("request has no top-level messages field"),
            Self::DuplicateMessages => {
                formatter.write_str("request has more than one top-level messages field")
            }
            Self::MessagesNotArray => {
                formatter.write_str("top-level messages value is not an array")
            }
            Self::Malformed(reason) => write!(formatter, "malformed request JSON: {reason}"),
        }
    }
}

impl std::error::Error for MessageArrayError {}

/// Replace the complete top-level `messages` array with encoded raw message objects.
///
/// Only the inclusive byte span from the original array's `[` through `]` is
/// replaced. All bytes before and after that span are copied verbatim.
pub fn replace_messages_array(
    body: &[u8],
    messages: &[Box<RawValue>],
) -> Result<Vec<u8>, MessageArrayError> {
    let (open, close) = locate_messages_array(body)?;
    let encoded_len = messages
        .iter()
        .map(|message| message.get().len())
        .sum::<usize>()
        .saturating_add(messages.len().saturating_sub(1))
        .saturating_add(2);
    let replaced_len = close + 1 - open;
    let mut output = Vec::with_capacity(
        body.len()
            .saturating_sub(replaced_len)
            .saturating_add(encoded_len),
    );
    output.extend_from_slice(&body[..open]);
    output.push(b'[');
    for (index, message) in messages.iter().enumerate() {
        if index > 0 {
            output.push(b',');
        }
        output.extend_from_slice(message.get().as_bytes());
    }
    output.push(b']');
    output.extend_from_slice(&body[close + 1..]);
    Ok(output)
}

/// Locate the inclusive byte span of exactly one top-level `messages` array.
fn locate_messages_array(body: &[u8]) -> Result<(usize, usize), MessageArrayError> {
    let mut scanner = Scanner::new(body);
    scanner.skip_ws();
    scanner.expect(b'{')?;

    let mut messages_span = None;
    let mut allow_close = true;
    loop {
        scanner.skip_ws();
        if scanner.peek() == Some(b'}') {
            if !allow_close {
                return Err(MessageArrayError::Malformed(format!(
                    "trailing comma before object close at byte {}",
                    scanner.pos
                )));
            }
            scanner.pos += 1;
            break;
        }
        if scanner.peek() != Some(b'"') {
            return Err(MessageArrayError::Malformed(format!(
                "expected object key or '}}' at byte {}",
                scanner.pos
            )));
        }

        let key = scanner.read_string()?;
        scanner.skip_ws();
        scanner.expect(b':')?;
        scanner.skip_ws();
        let value_start = scanner.pos;
        scanner.skip_value()?;
        let value_end = scanner.pos;

        if key == "messages" {
            if messages_span.is_some() {
                return Err(MessageArrayError::DuplicateMessages);
            }
            if body.get(value_start) != Some(&b'[') {
                return Err(MessageArrayError::MessagesNotArray);
            }
            messages_span = Some((value_start, value_end - 1));
        }

        scanner.skip_ws();
        match scanner.peek() {
            Some(b',') => {
                scanner.pos += 1;
                allow_close = false;
            }
            Some(b'}') => {
                scanner.pos += 1;
                break;
            }
            other => {
                return Err(MessageArrayError::Malformed(format!(
                    "expected ',' or '}}' after value at byte {}, got {other:?}",
                    scanner.pos
                )))
            }
        }
    }

    scanner.skip_ws();
    if scanner.peek().is_some() {
        return Err(MessageArrayError::Malformed(format!(
            "trailing bytes after top-level object at byte {}",
            scanner.pos
        )));
    }
    messages_span.ok_or(MessageArrayError::NoMessages)
}

/// A minimal JSON byte scanner with string/escape-aware container traversal.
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
        while matches!(self.peek(), Some(b' ' | b'\t' | b'\n' | b'\r')) {
            self.pos += 1;
        }
    }

    fn expect(&mut self, expected: u8) -> Result<(), MessageArrayError> {
        if self.peek() == Some(expected) {
            self.pos += 1;
            return Ok(());
        }
        Err(MessageArrayError::Malformed(format!(
            "expected {:?} at byte {}, got {:?}",
            expected as char,
            self.pos,
            self.peek().map(char::from)
        )))
    }

    /// Read and fully decode a JSON string. Decoding object keys matters because
    /// `"messages"` and `"mess\u0061ges"` are the same key and must participate in
    /// duplicate detection.
    fn read_string(&mut self) -> Result<String, MessageArrayError> {
        let start = self.pos;
        self.skip_string()?;
        serde_json::from_slice(&self.bytes[start..self.pos])
            .map_err(|error| MessageArrayError::Malformed(format!("invalid string: {error}")))
    }

    fn skip_string(&mut self) -> Result<(), MessageArrayError> {
        self.expect(b'"')?;
        loop {
            match self.peek() {
                None => {
                    return Err(MessageArrayError::Malformed(
                        "unterminated string".to_string(),
                    ))
                }
                Some(b'\\') => {
                    self.pos += 1;
                    if self.peek().is_none() {
                        return Err(MessageArrayError::Malformed(
                            "unterminated string escape".to_string(),
                        ));
                    }
                    self.pos += 1;
                }
                Some(b'"') => {
                    self.pos += 1;
                    return Ok(());
                }
                Some(control) if control < 0x20 => {
                    return Err(MessageArrayError::Malformed(format!(
                        "unescaped control byte in string at byte {}",
                        self.pos
                    )))
                }
                Some(_) => self.pos += 1,
            }
        }
    }

    fn skip_value(&mut self) -> Result<(), MessageArrayError> {
        self.skip_ws();
        match self.peek() {
            Some(b'"') => self.skip_string(),
            Some(b'{') | Some(b'[') => self.skip_container(),
            Some(_) => self.skip_scalar(),
            None => Err(MessageArrayError::Malformed(
                "unexpected end where a value was expected".to_string(),
            )),
        }
    }

    /// Skip one object or array while tracking both container kinds. JSON nesting
    /// must close in last-opened order, so mismatched delimiters fail closed.
    fn skip_container(&mut self) -> Result<(), MessageArrayError> {
        let first = self.peek().ok_or_else(|| {
            MessageArrayError::Malformed("unexpected end before container".to_string())
        })?;
        let mut expected = vec![match first {
            b'{' => b'}',
            b'[' => b']',
            _ => {
                return Err(MessageArrayError::Malformed(format!(
                    "expected container at byte {}",
                    self.pos
                )))
            }
        }];
        self.pos += 1;

        while let Some(close) = expected.last().copied() {
            match self.peek() {
                None => {
                    return Err(MessageArrayError::Malformed(
                        "unterminated container".to_string(),
                    ))
                }
                Some(b'"') => self.skip_string()?,
                Some(b'{') => {
                    expected.push(b'}');
                    self.pos += 1;
                }
                Some(b'[') => {
                    expected.push(b']');
                    self.pos += 1;
                }
                Some(actual) if actual == close => {
                    expected.pop();
                    self.pos += 1;
                }
                Some(b'}' | b']') => {
                    return Err(MessageArrayError::Malformed(format!(
                        "mismatched container close at byte {}",
                        self.pos
                    )))
                }
                Some(_) => self.pos += 1,
            }
        }
        Ok(())
    }

    fn skip_scalar(&mut self) -> Result<(), MessageArrayError> {
        let start = self.pos;
        while let Some(byte) = self.peek() {
            if matches!(byte, b',' | b'}' | b']' | b' ' | b'\t' | b'\n' | b'\r') {
                break;
            }
            self.pos += 1;
        }
        if self.pos == start {
            return Err(MessageArrayError::Malformed(format!(
                "empty scalar at byte {}",
                self.pos
            )));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn raw(value: &str) -> Box<RawValue> {
        RawValue::from_string(value.to_string()).expect("valid raw JSON")
    }

    #[test]
    fn replaces_only_messages_bytes() {
        let body = br#" {"model":"x","messages" : [ {"role":"user","content":"old"} ],"temperature":1.2300e+02} "#;
        let messages = vec![raw(
            r#"{"role":"user","content":[{"type":"text","text":"new"}]}"#,
        )];
        let rewritten = replace_messages_array(body, &messages).unwrap();
        assert_eq!(
            rewritten,
            br#" {"model":"x","messages" : [{"role":"user","content":[{"type":"text","text":"new"}]}],"temperature":1.2300e+02} "#
        );
    }

    #[test]
    fn preserves_opaque_raw_inside_encoded_message() {
        let opaque = r#"{"role":"assistant","content":[{"type":"reasoning","encrypted_content":"A\\u003dB","extra":{"n":1.2300}}]}"#;
        let rewritten =
            replace_messages_array(br#"{"messages":[],"stream":true}"#, &[raw(opaque)]).unwrap();
        assert!(rewritten
            .windows(opaque.len())
            .any(|window| window == opaque.as_bytes()));
    }

    #[test]
    fn escaped_messages_key_is_recognized() {
        let rewritten = replace_messages_array(
            br#"{"mess\u0061ges":[{"role":"user"}]}"#,
            &[raw(r#"{"role":"assistant","content":[]}"#)],
        )
        .unwrap();
        assert_eq!(
            rewritten,
            br#"{"mess\u0061ges":[{"role":"assistant","content":[]}]}"#
        );
    }

    #[test]
    fn escaped_and_plain_duplicate_is_rejected() {
        let error =
            replace_messages_array(br#"{"mess\u0061ges":[],"messages":[]}"#, &[]).unwrap_err();
        assert_eq!(error, MessageArrayError::DuplicateMessages);
    }

    #[test]
    fn nested_decoy_messages_key_is_ignored() {
        let body = br#"{"meta":{"messages":[1,2,{"x":"]"}]},"messages":[{"old":true}]}"#;
        let rewritten = replace_messages_array(body, &[raw(r#"{"new":true}"#)]).unwrap();
        assert_eq!(
            rewritten,
            br#"{"meta":{"messages":[1,2,{"x":"]"}]},"messages":[{"new":true}]}"#
        );
    }

    #[test]
    fn missing_or_non_array_messages_fails_closed() {
        assert_eq!(
            replace_messages_array(br#"{"model":"x"}"#, &[]).unwrap_err(),
            MessageArrayError::NoMessages
        );
        assert_eq!(
            replace_messages_array(br#"{"messages":null}"#, &[]).unwrap_err(),
            MessageArrayError::MessagesNotArray
        );
    }

    #[test]
    fn malformed_or_trailing_json_fails_closed() {
        for body in [
            br#"{"messages":[}"#.as_slice(),
            br#"{"messages":[]} garbage"#.as_slice(),
            br#"{"messages":[],}"#.as_slice(),
        ] {
            assert!(matches!(
                replace_messages_array(body, &[]),
                Err(MessageArrayError::Malformed(_))
            ));
        }
    }
}
