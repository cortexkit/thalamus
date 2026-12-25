//! Where values sit in a JSON document, by byte offset.
//!
//! The gateway changes a request or a response only where it has to (a tool's name, a
//! removed tool) and copies every other byte as Claude Code or Anthropic wrote it. A
//! re-rendered document would differ in spacing, key order and number spelling, which
//! changes what the provider's prompt cache sees and what Claude Code stores. So instead
//! of parsing into a value and printing it again, the gateway finds the byte ranges of the
//! few values it changes and splices only those. `serde_json` doesn't report offsets; this
//! scanner walks the relevant parts of the document and does.
//!
//! The scanner assumes a document `serde_json` has already accepted, and checks only what
//! it needs to find the requested spans. When enumerating an object's members, it rejects
//! duplicate keys rather than guessing which occurrence to edit. Finding the span of a
//! nested value does not enumerate its members or check them for duplicates.

use std::ops::Range;

/// A byte range of a document, end exclusive.
pub(super) type Span = Range<usize>;

/// One member of an object: its decoded key, where its key's literal starts, and where its
/// value sits.
pub(super) struct Member {
    pub key: String,
    pub start: usize,
    pub value: Span,
}

/// The document could not be walked at this byte offset.
#[derive(Debug, PartialEq, Eq)]
pub(super) struct Malformed(pub usize);

/// The span of the document's one top-level value, without surrounding whitespace.
pub(super) fn root(doc: &[u8]) -> Result<Span, Malformed> {
    let start = skip_ws(doc, 0);
    let end = value_end(doc, start)?;
    if skip_ws(doc, end) != doc.len() {
        return Err(Malformed(end));
    }
    Ok(start..end)
}

/// The members of the object at `span`, in document order.
pub(super) fn object(doc: &[u8], span: &Span) -> Result<Vec<Member>, Malformed> {
    let mut at = span.start;
    if doc.get(at) != Some(&b'{') {
        return Err(Malformed(at));
    }
    at = skip_ws(doc, at + 1);
    let mut members: Vec<Member> = Vec::new();
    if doc.get(at) == Some(&b'}') {
        return Ok(members);
    }
    loop {
        let key_start = at;
        let key_end = value_end(doc, at)?;
        let key = string(doc, &(at..key_end)).ok_or(Malformed(at))?;
        at = skip_ws(doc, key_end);
        if doc.get(at) != Some(&b':') {
            return Err(Malformed(at));
        }
        let value_start = skip_ws(doc, at + 1);
        let value_stop = value_end(doc, value_start)?;
        if members.iter().any(|member| member.key == key) {
            return Err(Malformed(at));
        }
        members.push(Member {
            key,
            start: key_start,
            value: value_start..value_stop,
        });
        at = skip_ws(doc, value_stop);
        match doc.get(at) {
            Some(b',') => at = skip_ws(doc, at + 1),
            Some(b'}') if at + 1 == span.end => return Ok(members),
            _ => return Err(Malformed(at)),
        }
    }
}

/// The spans of the items of the array at `span`, in order.
pub(super) fn array(doc: &[u8], span: &Span) -> Result<Vec<Span>, Malformed> {
    let mut at = span.start;
    if doc.get(at) != Some(&b'[') {
        return Err(Malformed(at));
    }
    at = skip_ws(doc, at + 1);
    let mut items = Vec::new();
    if doc.get(at) == Some(&b']') {
        return Ok(items);
    }
    loop {
        let end = value_end(doc, at)?;
        items.push(at..end);
        at = skip_ws(doc, end);
        match doc.get(at) {
            Some(b',') => at = skip_ws(doc, at + 1),
            Some(b']') if at + 1 == span.end => return Ok(items),
            _ => return Err(Malformed(at)),
        }
    }
}

/// The member named `key`, if the object has one.
pub(super) fn member<'a>(members: &'a [Member], key: &str) -> Option<&'a Member> {
    members.iter().find(|member| member.key == key)
}

/// The string the literal at `span` holds, or `None` when the span isn't a string.
pub(super) fn string(doc: &[u8], span: &Span) -> Option<String> {
    if doc.get(span.start) != Some(&b'"') {
        return None;
    }
    serde_json::from_slice(doc.get(span.clone())?).ok()
}

/// Whether the value at `span` is an object or an array.
pub(super) fn is_object(doc: &[u8], span: &Span) -> bool {
    doc.get(span.start) == Some(&b'{')
}

pub(super) fn is_array(doc: &[u8], span: &Span) -> bool {
    doc.get(span.start) == Some(&b'[')
}

fn skip_ws(doc: &[u8], mut at: usize) -> usize {
    while matches!(doc.get(at), Some(b' ' | b'\t' | b'\n' | b'\r')) {
        at += 1;
    }
    at
}

/// The offset just past the value starting at `start`.
fn value_end(doc: &[u8], start: usize) -> Result<usize, Malformed> {
    match doc.get(start) {
        Some(b'"') => string_end(doc, start),
        Some(b'{' | b'[') => container_end(doc, start),
        Some(_) => {
            let mut at = start;
            while let Some(byte) = doc.get(at) {
                if matches!(byte, b',' | b'}' | b']' | b' ' | b'\t' | b'\n' | b'\r') {
                    break;
                }
                at += 1;
            }
            Ok(at)
        }
        None => Err(Malformed(start)),
    }
}

fn string_end(doc: &[u8], start: usize) -> Result<usize, Malformed> {
    let mut at = start + 1;
    loop {
        match doc.get(at) {
            None => return Err(Malformed(start)),
            Some(b'\\') => at += 2,
            Some(b'"') => return Ok(at + 1),
            Some(_) => at += 1,
        }
    }
}

/// The end of the object or array at `start`. Strings are skipped whole, so a bracket
/// inside one never counts, and closes must match the last open container.
fn container_end(doc: &[u8], start: usize) -> Result<usize, Malformed> {
    let mut open = Vec::new();
    let mut at = start;
    loop {
        match doc.get(at) {
            None => return Err(Malformed(start)),
            Some(b'"') => {
                at = string_end(doc, at)?;
                continue;
            }
            Some(b'{') => open.push(b'}'),
            Some(b'[') => open.push(b']'),
            Some(close @ (b'}' | b']')) => {
                if open.pop() != Some(*close) {
                    return Err(Malformed(at));
                }
                if open.is_empty() {
                    return Ok(at + 1);
                }
            }
            Some(_) => {}
        }
        at += 1;
    }
}

/// Byte-range replacements applied to one document in a single pass.
#[derive(Default)]
pub(super) struct Edits(Vec<(Span, Vec<u8>)>);

impl Edits {
    pub(super) fn replace(&mut self, span: Span, with: Vec<u8>) {
        self.0.push((span, with));
    }

    pub(super) fn remove(&mut self, span: Span) {
        self.0.push((span, Vec::new()));
    }

    pub(super) fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// The document with every replacement made and every other byte unchanged.
    /// Overlapping replacements are refused rather than ordered by guesswork.
    pub(super) fn apply(mut self, doc: &[u8]) -> Result<Vec<u8>, Malformed> {
        self.0.sort_by_key(|(span, _)| span.start);
        let mut out = Vec::with_capacity(doc.len());
        let mut copied = 0;
        for (span, with) in self.0 {
            if span.start < copied || span.end > doc.len() || span.start > span.end {
                return Err(Malformed(span.start));
            }
            out.extend_from_slice(&doc[copied..span.start]);
            out.extend_from_slice(&with);
            copied = span.end;
        }
        out.extend_from_slice(&doc[copied..]);
        Ok(out)
    }
}

/// The spans that take the items at `removed` (sorted indices into `items`) out of their
/// array and leave valid JSON: an item followed by a kept item goes with the separator
/// after it; an item after the last kept one goes with the separator before it.
pub(super) fn removals(items: &[Span], removed: &[usize]) -> Vec<Span> {
    let last_kept = (0..items.len()).rev().find(|i| !removed.contains(i));
    removed
        .iter()
        .map(|&i| match last_kept {
            Some(kept) if i < kept => items[i].start..items[i + 1].start,
            _ if i == 0 => items[0].clone(),
            _ => items[i - 1].end..items[i].end,
        })
        .collect()
}

/// The spans that take the members at `removed` (sorted indices into `members`) out of
/// their object and leave valid JSON, as [`removals`] does for array items: each member
/// runs from its key to the end of its value.
pub(super) fn member_removals(members: &[Member], removed: &[usize]) -> Vec<Span> {
    let whole: Vec<Span> = members
        .iter()
        .map(|member| member.start..member.value.end)
        .collect();
    removals(&whole, removed)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Taking members out of an object leaves valid JSON and every other byte, wherever
    /// the member stands.
    #[test]
    fn removing_members_leaves_valid_json_and_every_other_byte() {
        let doc = r#"{ "a":1, "b" : [2] ,"c":{"d":3} }"#;
        let cases: &[(&[usize], &str)] = &[
            (&[0], r#"{ "b" : [2] ,"c":{"d":3} }"#),
            (&[1], r#"{ "a":1, "c":{"d":3} }"#),
            (&[2], r#"{ "a":1, "b" : [2] }"#),
            (&[0, 1, 2], "{  }"),
        ];
        for (removed, expected) in cases {
            let bytes = doc.as_bytes();
            let members = object(bytes, &root(bytes).unwrap()).unwrap();
            let mut edits = Edits::default();
            for span in member_removals(&members, removed) {
                edits.remove(span);
            }
            let out = String::from_utf8(edits.apply(bytes).unwrap()).unwrap();
            assert_eq!(&out, expected, "removing {removed:?}");
            serde_json::from_str::<serde_json::Value>(&out).unwrap();
        }
    }

    fn remove(doc: &str, removed: &[usize]) -> String {
        let doc = doc.as_bytes();
        let items = array(doc, &root(doc).unwrap()).unwrap();
        let mut edits = Edits::default();
        for span in removals(&items, removed) {
            edits.remove(span);
        }
        String::from_utf8(edits.apply(doc).unwrap()).unwrap()
    }

    #[test]
    fn removing_items_leaves_valid_json_and_every_other_byte() {
        let doc = r#"[ {"a":1}, "x" ,3,[4] ]"#;
        let cases: &[(&[usize], &str)] = &[
            (&[0], r#"[ "x" ,3,[4] ]"#),
            (&[1], r#"[ {"a":1}, 3,[4] ]"#),
            (&[3], r#"[ {"a":1}, "x" ,3 ]"#),
            (&[2, 3], r#"[ {"a":1}, "x" ]"#),
            (&[0, 1], r#"[ 3,[4] ]"#),
            (&[0, 3], r#"[ "x" ,3 ]"#),
            (&[0, 1, 2, 3], "[  ]"),
        ];
        for (removed, expected) in cases {
            let out = remove(doc, removed);
            assert_eq!(&out, expected, "removing {removed:?}");
            serde_json::from_str::<serde_json::Value>(&out).unwrap();
        }
    }

    #[test]
    fn brackets_and_quotes_inside_strings_do_not_move_the_walk() {
        let doc = br#"{"a":"}]\"[{","b":{"c":["]"]},"d":2}"#;
        let members = object(doc, &root(doc).unwrap()).unwrap();
        let keys: Vec<_> = members.iter().map(|m| m.key.as_str()).collect();
        assert_eq!(keys, ["a", "b", "d"]);
        assert_eq!(&doc[member(&members, "d").unwrap().value.clone()], b"2");
        assert_eq!(
            string(doc, &member(&members, "a").unwrap().value).unwrap(),
            "}]\"[{"
        );
    }

    #[test]
    fn a_key_named_twice_is_refused() {
        let doc = br#"{"name":"a","name":"b"}"#;
        assert!(object(doc, &root(doc).unwrap()).is_err());
    }

    #[test]
    fn escaped_keys_are_decoded() {
        let doc = br#"{"n\u0061me":"a"}"#;
        let members = object(doc, &root(doc).unwrap()).unwrap();
        assert!(member(&members, "name").is_some());
    }

    #[test]
    fn overlapping_edits_are_refused() {
        let mut edits = Edits::default();
        edits.remove(0..3);
        edits.remove(2..4);
        assert!(edits.apply(b"abcdef").is_err());
    }
}
