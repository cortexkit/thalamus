//! What a part's container holds: a header that says which part it is and lists its files, then
//! the files themselves, byte for byte.
//!
//! The frames are those of every stream of this module ([`crate::agent_streams::frame`]). Each
//! `session.admit` carries whole frames, so the stream ends between two frames wherever a copy
//! stopped. A copy that begins again writes its header and all its files behind what is there,
//! and offsets never start again after a discard. So a reader takes the *last* header, and finds
//! each file by its digest among everything before and after it.

use std::collections::{BTreeMap, BTreeSet};
use std::fs::File;
use std::io::{BufReader, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use cortexkit_role_agent_data::errors::ErrorBody;
use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};
use thalamus_harness_archive::{PartFile, SealedPart, Store};

use crate::agent_data::{
    receive::{
        failed,
        stage::{blocking, cut_page, first_page, io_error, malformed, mkdir, sync_directory},
    },
    unavailable,
};
use crate::agent_streams::{
    door::{Digest, Door, DoorError, Transport, PAYLOAD_CAP},
    frame::{self, Kind, HEADER_LEN},
};

/// The layout of these streams.
pub(crate) const STREAM_FORMAT: u64 = 1;
/// The largest payload of a frame that has an admit of its own.
const PAYLOAD: usize = PAYLOAD_CAP - HEADER_LEN;

/// Who goes on writing the part. Only that session's module may add to it.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum RunBy {
    /// The chat goes on in this session.
    Session(String),
    /// The chat left the part for another one, so it never changes again.
    Left,
}

#[derive(Clone, Debug, PartialEq, Deserialize, Serialize)]
pub(crate) struct Header {
    /// [`STREAM_FORMAT`].
    pub format: u64,
    /// The part with its last message, as every module opens it.
    pub part: SealedPart,
    /// The sealed session format, as `describe` names it.
    pub session_format: String,
    /// The names of the formats that the part's records are in.
    pub formats: Vec<String>,
    /// The numbers of the storage keys that lock the files.
    pub keys: Vec<u16>,
    /// The module that owns the chat's sessions, which alone may have the part deleted.
    pub owner: String,
    pub run_by: RunBy,
    /// How many header frames there are. A long list of files goes on in further ones.
    pub pages: u64,
    pub files: Vec<PartFile>,
}

/// A header frame after the first.
#[derive(Deserialize, Serialize)]
struct More {
    format: u64,
    page: u64,
    files: Vec<PartFile>,
}

impl Header {
    /// The payloads of the header's frames.
    fn encode(&self) -> Vec<Vec<u8>> {
        let mut lists: Vec<Vec<PartFile>> = vec![Vec::new()];
        let mut first = self.clone();
        first.files.clear();
        // Leave room for the page numbers, which aren't known yet.
        let room = PAYLOAD - 64;
        let mut used = bytes(&first).len();
        for file in &self.files {
            let size = bytes(file).len() + 1;
            if used + size > room {
                lists.push(Vec::new());
                used = 64;
            }
            used += size;
            lists.last_mut().expect("never empty").push(file.clone());
        }
        first.pages = lists.len() as u64;
        let mut lists = lists.into_iter();
        first.files = lists.next().unwrap_or_default();
        let more = lists.zip(1..).map(|(files, page)| {
            bytes(&More {
                format: self.format,
                page,
                files,
            })
        });
        let mut payloads = vec![bytes(&first)];
        payloads.extend(more);
        payloads
    }
}

fn bytes(value: &impl Serialize) -> Vec<u8> {
    serde_json::to_vec(value).expect("a header is JSON")
}

/// The frames of one copy, a batch for one admit at a time.
struct Frames {
    pages: std::vec::IntoIter<Vec<u8>>,
    page: Option<Vec<u8>>,
    files: std::vec::IntoIter<(PathBuf, PartFile)>,
    file: Option<Open>,
}

struct Open {
    file: File,
    listed: PartFile,
    left: u64,
    begun: bool,
    hash: Sha256,
}

impl Frames {
    fn new(header: &Header, files: Vec<(PathBuf, PartFile)>) -> Self {
        Self {
            pages: header.encode().into_iter(),
            page: None,
            files: files.into_iter(),
            file: None,
        }
    }

    /// Whole frames of at most one admit together. Empty after the last one.
    fn next(&mut self) -> Result<Vec<u8>, ErrorBody> {
        let mut batch = Vec::new();
        while let Some(page) = self.page.take().or_else(|| self.pages.next()) {
            if !batch.is_empty() && batch.len() + HEADER_LEN + page.len() > PAYLOAD_CAP {
                self.page = Some(page);
                return Ok(batch);
            }
            batch.extend(frame::encode(Kind::Header, &page));
        }
        while batch.len() + HEADER_LEN < PAYLOAD_CAP {
            if self.file.is_none() {
                let Some((path, listed)) = self.files.next() else {
                    break;
                };
                self.file = Some(Open {
                    file: File::open(path).map_err(copy_error)?,
                    left: listed.len,
                    listed,
                    begun: false,
                    hash: Sha256::new(),
                });
            }
            let open = self.file.as_mut().expect("opened above");
            let room = (PAYLOAD_CAP - batch.len() - HEADER_LEN) as u64;
            let len = open.left.min(room);
            let kind = if open.begun {
                Kind::FileAppend
            } else {
                Kind::FileSnapshot
            };
            batch.extend(frame::header(kind, len));
            let at = batch.len();
            batch.resize(at + len as usize, 0);
            open.file.read_exact(&mut batch[at..]).map_err(copy_error)?;
            open.hash.update(&batch[at..]);
            open.begun = true;
            open.left -= len;
            if open.left == 0 {
                let mut open = self.file.take().expect("opened above");
                let more = open.file.read(&mut [0]).map_err(copy_error)?;
                if more != 0 || format!("{:x}", open.hash.finalize()) != open.listed.sha256 {
                    return Err(copy_error("a file changed while it was copied"));
                }
            }
        }
        Ok(batch)
    }
}

fn copy_error(why: impl std::fmt::Display) -> ErrorBody {
    unavailable(format!(
        "the files of a sealed part can't be copied now: {why}"
    ))
}

fn door_error(error: DoorError) -> ErrorBody {
    unavailable(format!("Engram {}: {}", error.code, error.message))
}

/// Write `header` and `files` behind what `container` holds, and answer where they end.
/// `before` runs before the first byte goes out.
pub(crate) async fn fill(
    door: &Door<dyn Transport>,
    container: &str,
    header: &Header,
    files: Vec<(PathBuf, PartFile)>,
) -> Result<Digest, ErrorBody> {
    let start = door.offsets(container).await.map_err(door_error)?;
    let start = start.durable_offset;
    let mut end = start;
    let mut frames = Frames::new(header, files);
    loop {
        let batch;
        (frames, batch) = blocking(move || {
            let batch = frames.next()?;
            Ok((frames, batch))
        })
        .await?;
        if batch.is_empty() {
            break;
        }
        let admitted = door.admit(container, end, &batch).await;
        end += batch.len() as u64;
        if admitted.map_err(door_error)?.durable_offset != end {
            return Err(unavailable(
                "another writer used the container of a sealed part",
            ));
        }
    }
    let digest = door
        .digest(container, Some(end))
        .await
        .map_err(door_error)?;
    if digest.floor > start {
        return Err(unavailable(
            "a sealed part was discarded while it was written",
        ));
    }
    Ok(digest)
}

/// The last header of the part that `cut` carries in `container`, read without the files.
pub(super) async fn last_header(
    door: &Door<dyn Transport>,
    cut: &str,
    container: &str,
) -> Result<Header, ErrorBody> {
    let (mut page, digest) = first_page(door, cut, container).await?;
    let mut header = None;
    let mut at = digest.floor;
    loop {
        // Every frame that lies in the page, and past the first one that doesn't.
        while at < page.end_offset {
            let rest = &page.bytes[(at - page.from_offset) as usize..];
            let Some(start) = rest.get(..HEADER_LEN) else {
                break;
            };
            let (kind, len) =
                frame::parse_header(start, at).map_err(|why| malformed(why.to_string()))?;
            if len > PAYLOAD as u64 {
                return Err(too_large());
            }
            if kind == Kind::Header {
                match rest.get(HEADER_LEN..HEADER_LEN + len as usize) {
                    Some(payload) => take_header(&mut header, payload)?,
                    // A page that starts with the frame holds all of it.
                    None if at > page.from_offset => break,
                    None => return Err(malformed("the stream ends inside a frame")),
                }
            }
            at += HEADER_LEN as u64 + len;
        }
        if at >= digest.end {
            return complete(header);
        }
        if at == page.from_offset {
            return Err(malformed("the stream ends inside a frame"));
        }
        page = cut_page(door, cut, container, at, &digest).await?;
    }
}

fn too_large() -> ErrorBody {
    malformed("a frame of a sealed part is larger than one admit")
}

fn complete(header: Option<(Header, u64)>) -> Result<Header, ErrorBody> {
    match header {
        Some((header, pages)) if pages == header.pages => Ok(header),
        Some(_) => Err(malformed("the list of a sealed part's files is incomplete")),
        None => Err(malformed("the stream has no header")),
    }
}

/// Where the pieces of a file lie in the downloaded stream.
struct Pieces {
    len: u64,
    at: Vec<(u64, u64)>,
}

/// One file as the first pass reads it.
#[derive(Default)]
struct Reading {
    hash: Sha256,
    len: u64,
    at: Vec<(u64, u64)>,
}

/// Read the downloaded stream at `path`, which begins at offset `floor`, and write the files of
/// its last header into `staged`, a folder of its own.
pub(super) fn unpack(
    path: &Path,
    floor: u64,
    locator: &str,
    staged: &Arc<Store>,
    root: &Path,
) -> Result<Header, ErrorBody> {
    let file = crate::private_fs::open_regular(path).map_err(io_error)?;
    let mut stream = BufReader::with_capacity(PAYLOAD_CAP, file);
    let (header, found) = scan(&mut stream, floor)?;
    if header.part.locator != locator {
        return Err(malformed("the container holds another sealed part"));
    }
    let mut folders = BTreeSet::new();
    let mut names = BTreeSet::new();
    for file in &header.files {
        let pieces = found
            .get(&file.sha256)
            .filter(|pieces| pieces.len == file.len)
            .ok_or_else(|| malformed(format!("the stream lacks the file {}", file.name)))?;
        let to = staged
            .file(locator, &file.name)
            .map_err(|error| malformed(error.to_string()))?;
        if !names.insert(&file.name) {
            return Err(malformed(format!("the header lists {} twice", file.name)));
        }
        let folder = to.parent().expect("a part's file lies in a folder");
        make_folders(root, folder, &mut folders)?;
        write_out(&mut stream, pieces, file, &to, folder)?;
    }
    for folder in folders.iter().rev() {
        sync_directory(folder)?;
    }
    Ok(header)
}

fn make_folders(root: &Path, folder: &Path, made: &mut BTreeSet<PathBuf>) -> Result<(), ErrorBody> {
    let inside = folder.ancestors().take_while(|at| at.starts_with(root));
    let missing: Vec<_> = inside.filter(|at| !made.contains(*at)).collect();
    for at in missing.into_iter().rev() {
        mkdir(at)?;
        made.insert(at.to_owned());
    }
    Ok(())
}

fn write_out(
    stream: &mut BufReader<File>,
    pieces: &Pieces,
    file: &PartFile,
    to: &Path,
    folder: &Path,
) -> Result<(), ErrorBody> {
    let mut out = crate::private_fs::temp_file_in(folder).map_err(io_error)?;
    let mut hash = Sha256::new();
    for (at, len) in &pieces.at {
        stream.seek(SeekFrom::Start(*at)).map_err(io_error)?;
        copy(stream, *len, |bytes| {
            hash.update(bytes);
            out.write_all(bytes).map_err(io_error)
        })?;
    }
    if format!("{:x}", hash.finalize()) != file.sha256 {
        return Err(malformed("the downloaded stream changed while it was read"));
    }
    out.as_file().sync_all().map_err(io_error)?;
    out.persist(to).map_err(io_error)?;
    Ok(())
}

fn copy(
    from: &mut impl Read,
    len: u64,
    mut take: impl FnMut(&[u8]) -> Result<(), ErrorBody>,
) -> Result<(), ErrorBody> {
    let mut piece = vec![0; (len as usize).min(PAYLOAD_CAP)];
    let mut left = len;
    while left > 0 {
        let read = piece.len().min(left as usize);
        from.read_exact(&mut piece[..read])
            .map_err(|error| match error.kind() {
                std::io::ErrorKind::UnexpectedEof => malformed("the stream ends inside a frame"),
                _ => io_error(error),
            })?;
        take(&piece[..read])?;
        left -= read as u64;
    }
    Ok(())
}

/// The last header of the stream, and every file in it by its digest.
fn scan(
    stream: &mut BufReader<File>,
    floor: u64,
) -> Result<(Header, BTreeMap<String, Pieces>), ErrorBody> {
    use std::io::BufRead;
    let mut at = 0;
    let mut header: Option<(Header, u64)> = None;
    let mut found = BTreeMap::new();
    let mut reading: Option<Reading> = None;
    let mut finish = |reading: Option<Reading>| {
        if let Some(Reading { hash, len, at }) = reading {
            found.insert(format!("{:x}", hash.finalize()), Pieces { len, at });
        }
    };
    while !stream.fill_buf().map_err(io_error)?.is_empty() {
        let mut bytes = [0; HEADER_LEN];
        let mut read = 0;
        copy(stream, HEADER_LEN as u64, |piece| {
            bytes[read..read + piece.len()].copy_from_slice(piece);
            read += piece.len();
            Ok(())
        })?;
        let (kind, len) =
            frame::parse_header(&bytes, floor + at).map_err(|why| malformed(why.to_string()))?;
        at += HEADER_LEN as u64;
        if len > PAYLOAD_CAP as u64 {
            return Err(malformed(
                "a frame of a sealed part is larger than one admit",
            ));
        }
        match kind {
            Kind::Header => {
                finish(reading.take());
                let mut payload = Vec::with_capacity(len as usize);
                copy(stream, len, |piece| {
                    payload.extend_from_slice(piece);
                    Ok(())
                })?;
                take_header(&mut header, &payload)?;
            }
            Kind::FileSnapshot | Kind::FileAppend => {
                if kind == Kind::FileSnapshot {
                    finish(reading.replace(Reading::default()));
                }
                let file = reading
                    .as_mut()
                    .ok_or_else(|| malformed("a file goes on that didn't begin"))?;
                copy(stream, len, |piece| {
                    file.hash.update(piece);
                    Ok(())
                })?;
                file.len += len;
                file.at.push((at, len));
            }
            other => {
                return Err(malformed(format!(
                    "a sealed part has no {} frame",
                    other.name()
                )))
            }
        }
        at += len;
    }
    finish(reading);
    Ok((complete(header)?, found))
}

/// Take in one header frame. A first one replaces what was read before it.
fn take_header(header: &mut Option<(Header, u64)>, payload: &[u8]) -> Result<(), ErrorBody> {
    #[derive(Deserialize)]
    struct Which {
        format: u64,
        page: Option<u64>,
    }
    let bad = |error: serde_json::Error| malformed(format!("header frame: {error}"));
    let which: Which = serde_json::from_slice(payload).map_err(bad)?;
    if which.format != STREAM_FORMAT {
        return Err(failed(
            "sealed_part_stream_unknown",
            format!(
                "the sealed part was written in stream format {}, which this version doesn't know",
                which.format
            ),
        ));
    }
    let Some(page) = which.page else {
        *header = Some((serde_json::from_slice(payload).map_err(bad)?, 1));
        return Ok(());
    };
    match header {
        Some((header, pages)) if *pages == page => {
            let more: More = serde_json::from_slice(payload).map_err(bad)?;
            header.files.extend(more.files);
            *pages += 1;
            Ok(())
        }
        _ => Err(malformed("a page of a list of files is missing")),
    }
}

#[cfg(test)]
mod tests;
