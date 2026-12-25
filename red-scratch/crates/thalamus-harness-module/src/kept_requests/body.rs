//! The body of a kept request, whose files are kept once.
//!
//! A chat sends every photo and file in its context again with each request, as base64 text
//! in the JSON body. Eight requests of a chat with photos are mostly the same bytes.
use bytes::{Bytes, BytesMut};

/// The shortest base64 text that is shared between requests.
const FILE: usize = 32 * 1024;

struct Piece {
    bytes: Bytes,
    file: bool,
}

/// A request's body exactly as it was sent, in pieces: each file in it is one of its own.
pub(crate) struct KeptBody {
    pieces: Vec<Piece>,
    len: usize,
}

impl From<Bytes> for KeptBody {
    fn from(body: Bytes) -> Self {
        let mut pieces = Vec::new();
        let mut from = 0;
        for file in files(&body) {
            if file.start > from {
                pieces.push(Piece {
                    bytes: body.slice(from..file.start),
                    file: false,
                });
            }
            from = file.end;
            pieces.push(Piece {
                bytes: body.slice(file),
                file: true,
            });
        }
        if from < body.len() || pieces.is_empty() {
            pieces.push(Piece {
                bytes: body.slice(from..),
                file: false,
            });
        }
        Self {
            pieces,
            len: body.len(),
        }
    }
}

impl KeptBody {
    pub(crate) fn len(&self) -> usize {
        self.len
    }

    /// The body in one piece.
    pub(crate) fn whole(&self) -> Bytes {
        if let [only] = &self.pieces[..] {
            return only.bytes.clone();
        }
        let mut whole = BytesMut::with_capacity(self.len);
        for piece in &self.pieces {
            whole.extend_from_slice(&piece.bytes);
        }
        whole.freeze()
    }

    /// Take each file that one of `earlier` holds from there, and let go of the memory the
    /// request came in.
    pub(super) fn share<'a>(&mut self, earlier: impl Iterator<Item = &'a Self> + Clone) {
        if !self.pieces.iter().any(|piece| piece.file) {
            return;
        }
        for piece in &mut self.pieces {
            let same = piece.file.then(|| {
                earlier
                    .clone()
                    .flat_map(|body| &body.pieces)
                    .find(|other| other.file && other.bytes == piece.bytes)
            });
            piece.bytes = match same.flatten() {
                Some(other) => other.bytes.clone(),
                None => Bytes::copy_from_slice(&piece.bytes),
            };
        }
    }

    /// The memory this body holds beyond what `seen` already counts, which it is added to.
    pub(super) fn held(&self, seen: &mut std::collections::HashSet<*const u8>) -> usize {
        let new = self
            .pieces
            .iter()
            .filter(|piece| !piece.file || seen.insert(piece.bytes.as_ptr()));
        new.map(|piece| piece.bytes.len()).sum()
    }
}

/// Where `body` holds at least [`FILE`] bytes of base64 in a row. Text is passed over in
/// steps of that length, so it costs next to nothing.
fn files(body: &[u8]) -> Vec<std::ops::Range<usize>> {
    let base64 = |byte: &u8| byte.is_ascii_alphanumeric() || b"+/=-_".contains(byte);
    let mut files = Vec::new();
    let mut passed = 0;
    let mut at = FILE - 1;
    while at < body.len() {
        if !base64(&body[at]) {
            at += FILE;
            continue;
        }
        let before = body[passed..at].iter().rev().take_while(|b| base64(b));
        let start = at - before.count();
        let end = at + body[at..].iter().take_while(|b| base64(b)).count();
        if end - start >= FILE {
            files.push(start..end);
        }
        passed = end;
        at = end + FILE;
    }
    files
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Whatever is around it and wherever it is, a file is found, and the body stays the same.
    #[test]
    fn a_file_is_found_at_any_place_and_the_body_stays_byte_for_byte() {
        let file = "iVBORw0KGgo/+A==".repeat(FILE / 16);
        for before in [0, 1, FILE - 1, FILE, 3 * FILE + 17] {
            let text = "a b ".repeat(before / 4 + 1);
            let text = &text[text.len() - before..];
            let body = format!("{text}\"{file}\",\"{}\",\"{file}\"}}", &file[1..]);
            let kept = KeptBody::from(Bytes::from(body.clone()));
            let found: Vec<_> = kept.pieces.iter().filter(|piece| piece.file).collect();
            assert_eq!(found.len(), 2, "{before}");
            assert!(found.iter().all(|piece| piece.bytes == file), "{before}");
            assert_eq!(kept.whole(), body);
            assert_eq!(kept.len(), body.len());
        }
        for short in ["", "{}", &"words ".repeat(FILE)] {
            let kept = KeptBody::from(Bytes::from(short.to_owned()));
            assert_eq!(
                (kept.pieces.len(), kept.whole()),
                (1, short.to_owned().into())
            );
        }
    }
}
