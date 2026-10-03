//! Receiving a transform reply that Magic Context delivered as a series of pages.
//!
//! Every Claude Code session shares one consumer connection to Magic Context, and the
//! daemon caps how many outbound bytes it will queue for a connection. A single reply
//! of several megabytes fits into an empty queue, but the next frame queued behind it
//! is refused and the daemon closes the connection, failing every transform in flight
//! at once. A caller that sets `accept_reply_pages` on its request lets Magic Context
//! send a large reply in pages instead: the response to the request itself is page 0,
//! and the caller pulls each later page with its own `reply.page` request on the same
//! route. A reply small enough to travel whole still arrives unchanged.
//!
//! Each page carries a slice of the reply's original serialized bytes. The slices are
//! joined in order and the result is accepted only when its length and SHA-256 digest
//! both match what page 0 announced. Anything else abandons the pass: a partial or
//! reordered reply must never be parsed, and running the transform again to recover
//! would repeat work Magic Context may already have committed.

use std::fmt;
use std::future::Future;

use serde::de::IgnoredAny;
use serde::Deserialize;
use sha2::{Digest, Sha256};
use subc_protocol::MAX_FRAME_BODY_LEN;

/// One page of a reply, as Magic Context sends it under the `reply_page` key.
#[derive(Debug, Clone, Deserialize)]
pub(super) struct ReplyPage {
    /// Lowercase hex SHA-256 of the complete reply; it also names the series when
    /// asking for later pages.
    id: String,
    index: u64,
    total: u64,
    /// Length in bytes of the complete reply.
    bytes: u64,
    /// This page's slice of the reply. Magic Context cuts slices on character
    /// boundaries, so each one is valid UTF-8 on its own.
    data: String,
}

#[derive(Deserialize)]
struct PageEnvelope {
    reply_page: ReplyPage,
}

/// Only asks whether the top-level `reply_page` key is present, so an ordinary reply
/// is not decoded into a second copy just to find out it is not a page.
#[derive(Deserialize)]
struct PageProbe {
    #[serde(default)]
    reply_page: Option<IgnoredAny>,
}

/// What a transform call answered with.
#[derive(Debug)]
pub(super) enum ReplyShape {
    /// The reply itself, exactly as received.
    Whole(Vec<u8>),
    /// The first page of a reply that must be assembled before it can be read.
    Paged(ReplyPage),
}

/// Why a paged reply could not be assembled.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum PageError {
    /// A page frame did not have the page shape at all.
    Malformed(String),
    /// Page 0 announced a series no real reply could produce.
    ImpossibleHeader(String),
    /// A later page does not continue the series page 0 started.
    OutOfSeries(String),
    /// The joined bytes are not as long as page 0 said the reply is.
    Length { declared: u64, received: u64 },
    /// The joined bytes do not hash to the id page 0 gave.
    Digest { declared: String, actual: String },
    /// Fetching a later page failed, including Magic Context answering with an error
    /// because the page expired or belongs to another route.
    Fetch { index: u64, reason: String },
}

impl fmt::Display for PageError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Malformed(reason) => write!(f, "malformed reply page: {reason}"),
            Self::ImpossibleHeader(reason) => write!(f, "impossible reply page header: {reason}"),
            Self::OutOfSeries(reason) => write!(f, "reply page out of series: {reason}"),
            Self::Length { declared, received } => write!(
                f,
                "reply pages joined to {received} bytes, but the reply is {declared} bytes"
            ),
            Self::Digest { declared, actual } => write!(
                f,
                "reply pages hash to {actual}, but the reply's digest is {declared}"
            ),
            Self::Fetch { index, reason } => {
                write!(f, "fetching reply page {index} failed: {reason}")
            }
        }
    }
}

/// Decide whether a transform call's reply is whole or the first of a series of pages.
///
/// A reply without a top-level `reply_page` key is returned untouched, including one
/// that is not valid JSON at all, so the caller decodes and reports it exactly as it
/// would a reply from a Magic Context that never pages.
pub(super) fn classify(reply: Vec<u8>) -> Result<ReplyShape, PageError> {
    match serde_json::from_slice::<PageProbe>(&reply) {
        Ok(PageProbe {
            reply_page: Some(_),
        }) => parse_page(&reply).map(ReplyShape::Paged),
        _ => Ok(ReplyShape::Whole(reply)),
    }
}

fn parse_page(frame: &[u8]) -> Result<ReplyPage, PageError> {
    serde_json::from_slice::<PageEnvelope>(frame)
        .map(|envelope| envelope.reply_page)
        .map_err(|e| PageError::Malformed(e.to_string()))
}

/// The body that asks Magic Context for one later page of a series.
fn page_request(id: &str, index: u64) -> Vec<u8> {
    serde_json::to_vec(&serde_json::json!({
        "method": "reply.page",
        "reply_page_id": id,
        "reply_page_index": index,
    }))
    .expect("a reply page request is plain JSON")
}

/// Join a paged reply, starting from the page 0 the transform call returned.
///
/// `fetch` sends one `reply.page` request body on the transform's route and returns
/// the frame that came back, or why none did. It is called once for each index from 1 up to the last,
/// in order, and never again for an index. Returns the reply's original serialized
/// bytes, verified against the length and digest page 0 announced.
///
/// The caller bounds the whole call with the transform's own deadline; nothing here
/// waits on a clock of its own.
pub(super) async fn assemble<F, Fut>(first: ReplyPage, mut fetch: F) -> Result<Vec<u8>, PageError>
where
    F: FnMut(Vec<u8>) -> Fut,
    Fut: Future<Output = Result<Vec<u8>, String>>,
{
    if first.index != 0 {
        return Err(PageError::ImpossibleHeader(format!(
            "the transform call returned page {} instead of page 0",
            first.index
        )));
    }
    // The buffer below is sized from this header before any page is verified, so a
    // length the transport could never have delivered as one reply is refused first.
    // That is the subc frame body limit, the same bound a reply sent whole meets.
    if first.bytes > u64::from(MAX_FRAME_BODY_LEN) {
        return Err(PageError::ImpossibleHeader(format!(
            "a {}-byte reply exceeds the {MAX_FRAME_BODY_LEN}-byte frame limit",
            first.bytes
        )));
    }
    // Every page carries at least one byte, so a series longer than the reply is not
    // one Magic Context could have produced. Checking it also bounds how many
    // requests a bad header can make this loop send.
    if first.total == 0 || first.total > first.bytes {
        return Err(PageError::ImpossibleHeader(format!(
            "{} pages cannot carry a {}-byte reply",
            first.total, first.bytes
        )));
    }

    let declared = first.bytes;
    let mut joined = Vec::with_capacity(declared as usize);
    append(&mut joined, declared, &first.data)?;
    for index in 1..first.total {
        let frame = fetch(page_request(&first.id, index))
            .await
            .map_err(|reason| PageError::Fetch { index, reason })?;
        let page = parse_page(&frame)?;
        if page.id != first.id
            || page.index != index
            || page.total != first.total
            || page.bytes != first.bytes
        {
            return Err(PageError::OutOfSeries(format!(
                "asked for page {index} of {} ({}), got page {} of {} ({}, {} bytes)",
                first.total, first.id, page.index, page.total, page.id, page.bytes
            )));
        }
        append(&mut joined, declared, &page.data)?;
    }

    if joined.len() as u64 != declared {
        return Err(PageError::Length {
            declared,
            received: joined.len() as u64,
        });
    }
    let actual = format!("{:x}", Sha256::digest(&joined));
    if actual != first.id {
        return Err(PageError::Digest {
            declared: first.id,
            actual,
        });
    }
    Ok(joined)
}

/// Add one page's slice, refusing to grow past the announced length so a series that
/// overruns it cannot claim more memory than the header was checked against.
fn append(joined: &mut Vec<u8>, declared: u64, data: &str) -> Result<(), PageError> {
    let received = joined.len() as u64 + data.len() as u64;
    if received > declared {
        return Err(PageError::Length { declared, received });
    }
    joined.extend_from_slice(data.as_bytes());
    Ok(())
}

/// Cut a reply into page frames the way Magic Context does, for tests that need to
/// serve one: slices of at most `chunk` bytes, each ending on a character boundary.
#[cfg(test)]
pub(super) fn page_frames(reply: &str, chunk: usize) -> Vec<Vec<u8>> {
    let id = format!("{:x}", Sha256::digest(reply.as_bytes()));
    let mut bounds = vec![0];
    let mut start = 0;
    while start < reply.len() {
        let mut end = (start + chunk).min(reply.len());
        while !reply.is_char_boundary(end) {
            end -= 1;
        }
        bounds.push(end);
        start = end;
    }
    let total = bounds.len() - 1;
    (0..total)
        .map(|index| {
            serde_json::to_vec(&serde_json::json!({"reply_page": {
                "id": id,
                "index": index,
                "total": total,
                "bytes": reply.len(),
                "data": &reply[bounds[index]..bounds[index + 1]],
            }}))
            .unwrap()
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::RefCell;

    /// A reply with multi-byte characters of every width, long enough to need pages.
    fn sample_reply() -> String {
        let mut text = String::from(r#"{"status":"ok","ck_messages":[{"text":""#);
        for i in 0..200 {
            text.push_str(&format!("line {i}: é 日本語 🦀 "));
        }
        text.push_str(r#""}]}"#);
        text
    }

    fn first_of(frames: &[Vec<u8>]) -> ReplyPage {
        match classify(frames[0].clone()).unwrap() {
            ReplyShape::Paged(page) => page,
            ReplyShape::Whole(_) => panic!("page 0 was not recognised as a page"),
        }
    }

    /// Serve later pages from `frames`, recording every request body it was sent.
    struct Server {
        frames: Vec<Vec<u8>>,
        requests: RefCell<Vec<serde_json::Value>>,
    }

    impl Server {
        fn new(frames: Vec<Vec<u8>>) -> Self {
            Self {
                frames,
                requests: RefCell::new(Vec::new()),
            }
        }

        fn fetch(&self, body: Vec<u8>) -> impl Future<Output = Result<Vec<u8>, String>> {
            let request: serde_json::Value = serde_json::from_slice(&body).unwrap();
            let index = request["reply_page_index"].as_u64().unwrap() as usize;
            self.requests.borrow_mut().push(request);
            let frame = self.frames[index].clone();
            async move { Ok(frame) }
        }
    }

    /// A fetcher for series that must be complete without asking for another page.
    async fn never_fetch(body: Vec<u8>) -> Result<Vec<u8>, String> {
        panic!(
            "a page was fetched that should not have been: {}",
            String::from_utf8_lossy(&body)
        )
    }

    /// Re-serialize a page frame after `edit` changes it.
    fn edited(frame: &[u8], edit: impl FnOnce(&mut serde_json::Value)) -> Vec<u8> {
        let mut value: serde_json::Value = serde_json::from_slice(frame).unwrap();
        edit(&mut value["reply_page"]);
        serde_json::to_vec(&value).unwrap()
    }

    #[tokio::test]
    async fn a_multi_page_reply_round_trips_byte_identical() {
        let reply = sample_reply();
        let frames = page_frames(&reply, 333);
        assert!(frames.len() > 3, "too few pages to prove ordering");
        let server = Server::new(frames.clone());

        let joined = assemble(first_of(&frames), |body| server.fetch(body))
            .await
            .unwrap();

        assert_eq!(joined, reply.as_bytes());
        // Each later page was asked for exactly once, in order, by the series id.
        let requests = server.requests.borrow();
        let id = format!("{:x}", Sha256::digest(reply.as_bytes()));
        assert_eq!(requests.len(), frames.len() - 1);
        for (offset, request) in requests.iter().enumerate() {
            assert_eq!(request["method"], "reply.page");
            assert_eq!(request["reply_page_id"], id.as_str());
            assert_eq!(request["reply_page_index"], (offset + 1) as u64);
        }
    }

    /// A chunk size that does not divide the characters' widths forces cuts to move
    /// back to a boundary; the joined bytes must still be exactly the original.
    #[tokio::test]
    async fn multi_byte_characters_survive_every_cut_position() {
        let reply = sample_reply();
        for chunk in [4, 5, 7, 11] {
            let frames = page_frames(&reply, chunk);
            let server = Server::new(frames.clone());
            let joined = assemble(first_of(&frames), |body| server.fetch(body))
                .await
                .unwrap();
            assert_eq!(joined, reply.as_bytes(), "chunk size {chunk}");
        }
    }

    #[tokio::test]
    async fn a_single_page_series_needs_no_fetch() {
        let reply = sample_reply();
        let frames = page_frames(&reply, reply.len());
        assert_eq!(frames.len(), 1);
        let joined = assemble(first_of(&frames), never_fetch).await.unwrap();
        assert_eq!(joined, reply.as_bytes());
    }

    #[test]
    fn a_reply_without_a_page_key_is_returned_untouched() {
        for reply in [
            br#"{"status":"ok","ck_messages":[]}"#.to_vec(),
            b"not json at all".to_vec(),
            Vec::new(),
        ] {
            match classify(reply.clone()).unwrap() {
                ReplyShape::Whole(bytes) => assert_eq!(bytes, reply),
                ReplyShape::Paged(_) => panic!("an ordinary reply was taken for a page"),
            }
        }
    }

    #[tokio::test]
    async fn a_page_whose_bytes_do_not_match_the_digest_is_refused() {
        let reply = sample_reply();
        let mut frames = page_frames(&reply, 333);
        // Same length, one character changed, still valid JSON: only the digest can
        // tell this apart from the real reply.
        frames[2] = edited(&frames[2], |page| {
            let data = page["data"].as_str().unwrap().replacen("line", "lime", 1);
            page["data"] = data.into();
        });
        let server = Server::new(frames.clone());

        let error = assemble(first_of(&frames), |body| server.fetch(body))
            .await
            .unwrap_err();

        assert!(
            matches!(error, PageError::Digest { .. }),
            "a corrupt page was not refused on its digest: {error}"
        );
    }

    /// Page 0 says the reply is one byte longer than the pages carry, and its id is the
    /// digest of what they do carry, so only the length check can refuse it.
    #[tokio::test]
    async fn pages_shorter_than_the_announced_length_are_refused() {
        let reply = sample_reply();
        let frames: Vec<Vec<u8>> = page_frames(&reply, 333)
            .iter()
            .map(|frame| {
                edited(frame, |page| {
                    page["bytes"] = (reply.len() as u64 + 1).into();
                })
            })
            .collect();
        let server = Server::new(frames.clone());

        let error = assemble(first_of(&frames), |body| server.fetch(body))
            .await
            .unwrap_err();

        assert_eq!(
            error,
            PageError::Length {
                declared: reply.len() as u64 + 1,
                received: reply.len() as u64,
            }
        );
    }

    #[tokio::test]
    async fn pages_longer_than_the_announced_length_are_refused_as_they_arrive() {
        let reply = sample_reply();
        let frames: Vec<Vec<u8>> = page_frames(&reply, 333)
            .iter()
            .map(|frame| edited(frame, |page| page["bytes"] = 400.into()))
            .collect();
        let server = Server::new(frames.clone());

        let error = assemble(first_of(&frames), |body| server.fetch(body))
            .await
            .unwrap_err();

        assert!(
            matches!(error, PageError::Length { declared: 400, received } if received > 400),
            "an overrunning series was not stopped at the announced length: {error}"
        );
        assert_eq!(
            server.requests.borrow().len(),
            1,
            "pages kept being fetched after the series overran its length"
        );
    }

    #[tokio::test]
    async fn a_repeated_or_reordered_page_is_refused() {
        let reply = sample_reply();
        let frames = page_frames(&reply, 333);
        for (label, served) in [("repeated", 1usize), ("reordered", 3usize)] {
            let mut wrong = frames.clone();
            // Asked for page 2, Magic Context's answer is some other page of the series.
            wrong[2] = frames[served].clone();
            let server = Server::new(wrong);
            let error = assemble(first_of(&frames), |body| server.fetch(body))
                .await
                .unwrap_err();
            assert!(
                matches!(error, PageError::OutOfSeries(_)),
                "a {label} page was not refused as out of series: {error}"
            );
        }
    }

    #[tokio::test]
    async fn a_page_from_another_reply_is_refused() {
        let reply = sample_reply();
        let other = format!("{reply} ");
        let frames = page_frames(&reply, 333);
        let mut mixed = frames.clone();
        mixed[1] = page_frames(&other, 333)[1].clone();
        let server = Server::new(mixed);

        let error = assemble(first_of(&frames), |body| server.fetch(body))
            .await
            .unwrap_err();

        assert!(
            matches!(&error, PageError::OutOfSeries(reason) if reason.contains("got page 1")),
            "a page of another reply was accepted into this one: {error}"
        );
    }

    #[tokio::test]
    async fn a_page_with_a_different_total_is_refused() {
        let reply = sample_reply();
        let frames = page_frames(&reply, 333);
        let mut wrong = frames.clone();
        wrong[1] = edited(&frames[1], |page| page["total"] = 999.into());
        let server = Server::new(wrong);

        let error = assemble(first_of(&frames), |body| server.fetch(body))
            .await
            .unwrap_err();

        assert!(matches!(error, PageError::OutOfSeries(_)), "{error}");
    }

    /// Magic Context answers `reply.page` with an error once a page has expired or
    /// when the route changed. The error ends the assembly; no later page is asked for.
    #[tokio::test]
    async fn an_error_reply_mid_series_ends_the_assembly() {
        let reply = sample_reply();
        let frames = page_frames(&reply, 333);
        let calls = RefCell::new(0u64);

        let error = assemble(first_of(&frames), |body| {
            let index = serde_json::from_slice::<serde_json::Value>(&body).unwrap()
                ["reply_page_index"]
                .as_u64()
                .unwrap();
            *calls.borrow_mut() += 1;
            let frame = frames[index as usize].clone();
            async move {
                if index == 2 {
                    Err("reply_page_missing".to_string())
                } else {
                    Ok(frame)
                }
            }
        })
        .await
        .unwrap_err();

        assert_eq!(
            error,
            PageError::Fetch {
                index: 2,
                reason: "reply_page_missing".into()
            }
        );
        assert_eq!(*calls.borrow(), 2, "pages were fetched after the error");
    }

    #[tokio::test]
    async fn a_header_no_reply_could_have_is_refused_before_fetching() {
        let reply = sample_reply();
        let frames = page_frames(&reply, 333);
        let over_limit = u64::from(MAX_FRAME_BODY_LEN) + 1;
        for (label, edit) in [
            (
                "not page 0",
                Box::new(|page: &mut serde_json::Value| page["index"] = 1.into())
                    as Box<dyn Fn(&mut serde_json::Value)>,
            ),
            (
                "over the frame limit",
                Box::new(move |page: &mut serde_json::Value| {
                    page["bytes"] = over_limit.into();
                }),
            ),
            (
                "no pages",
                Box::new(|page: &mut serde_json::Value| page["total"] = 0.into()),
            ),
            (
                "more pages than bytes",
                Box::new(|page: &mut serde_json::Value| page["total"] = 10_000_000.into()),
            ),
        ] {
            let first = first_of(&[edited(&frames[0], edit)]);
            let error = assemble(first, never_fetch).await.unwrap_err();
            assert!(
                matches!(error, PageError::ImpossibleHeader(_)),
                "{label}: {error}"
            );
        }
    }

    #[test]
    fn a_page_key_without_a_page_shape_is_malformed() {
        let error = classify(br#"{"reply_page":{"id":"abc"}}"#.to_vec()).unwrap_err();
        assert!(matches!(error, PageError::Malformed(_)), "{error}");
    }
}
