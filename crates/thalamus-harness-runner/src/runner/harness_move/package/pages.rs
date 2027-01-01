//! Reading a stored package back in pages, and deleting it.

use super::unavailable;
use crate::private_fs;
use crate::runner::Refusal;
use cortexkit_role_llm_runner::content_digest::sha256_hex;
use cortexkit_role_llm_runner::errors::{HARNESS_MOVE_MEDIA_GONE, HARNESS_MOVE_PACKAGE_GONE};
use serde::{Deserialize, Serialize};
use std::fs::{self, File};
use std::io::{self, BufRead, BufReader, Read, Seek, SeekFrom};
use std::path::Path;

/// The most bytes one page holds, and the most a reader may ask for.
pub const PAGE_MAX: u64 = 1 << 20;

pub(in crate::runner::harness_move) const PACKAGE: &str = "package.jsonl";
pub(super) const LIST: &str = "media.jsonl";
pub(in crate::runner::harness_move) const MEDIA: &str = "media";

/// One media reference of the package, as `media.jsonl` lists it.
#[derive(Debug, Deserialize, PartialEq, Serialize)]
pub(super) struct Listed {
    pub media_ref: String,
    /// Names the file in `media/`.
    pub sha256: String,
    pub bytes: u64,
}

/// The file that stands in the place of a medium whose bytes nobody has any more.
pub(super) fn gone(sha256: &str) -> String {
    format!("{sha256}.gone")
}

/// The file with the medium `sha256` in the folder `media`. One whose bytes are gone refuses
/// `harness_move_media_gone`, which no repetition changes.
fn open_medium(media: &Path, sha256: &str) -> Result<File, Refusal> {
    open(media, &media.join(sha256)).map_err(|refusal| {
        let marked = || open(media, &media.join(gone(sha256))).is_ok();
        if refusal.code == HARNESS_MOVE_PACKAGE_GONE && marked() {
            media_gone(sha256)
        } else {
            refusal
        }
    })
}

/// Nobody has the bytes of the medium `sha256` any more.
pub(in crate::runner::harness_move) fn media_gone(sha256: &str) -> Refusal {
    Refusal::new(
        HARNESS_MOVE_MEDIA_GONE,
        "a picture or file of the chat doesn't exist any more",
        Some(serde_json::json!({"sha256": sha256})),
    )
}

/// Some bytes of a package or of one of its media.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Page {
    pub offset: u64,
    pub data: Vec<u8>,
    /// The SHA-256 of `data`.
    pub sha256: String,
    /// Where the next page starts, `None` on the last one.
    pub next_offset: Option<u64>,
}

/// The bytes of the package in `folder` from `offset`, at most `limit`. Reads the disk.
pub fn page(folder: &Path, offset: u64, limit: u64) -> Result<Page, Refusal> {
    read(&mut package(folder)?, None, offset, limit)
}

/// The bytes of one of the package's media, with the same rules. `media_ref` is compared with
/// the references the package lists. It never becomes part of a path.
pub fn media_page(
    folder: &Path,
    media_ref: &str,
    offset: u64,
    limit: u64,
) -> Result<Page, Refusal> {
    package(folder)?;
    let mut list = BufReader::new(open(folder, &folder.join(LIST))?);
    let mut line = String::new();
    let listed = loop {
        line.clear();
        if list.read_line(&mut line).map_err(unavailable)? == 0 {
            return Err(Refusal::invalid("media_ref"));
        }
        let listed: Listed = serde_json::from_str(&line).map_err(unavailable)?;
        if listed.media_ref == media_ref {
            break listed;
        }
    };
    let mut file = open_medium(&folder.join(MEDIA), &listed.sha256)?;
    read(&mut file, Some(listed.bytes), offset, limit)
}

/// All bytes of the medium with the digest `sha256`, or `None` when they aren't stored whole.
/// The caller took the digest from the package, whose reader checked that it is one.
pub fn medium(folder: &Path, sha256: &str, bytes: u64) -> Result<Option<Vec<u8>>, Refusal> {
    let mut file = match open_medium(&folder.join(MEDIA), sha256) {
        Ok(file) => file,
        Err(refusal) if refusal.code == HARNESS_MOVE_PACKAGE_GONE => return Ok(None),
        Err(refusal) => return Err(refusal),
    };
    if file.metadata().map_err(unavailable)?.len() != bytes {
        return Ok(None);
    }
    let mut data = Vec::new();
    file.read_to_end(&mut data).map_err(unavailable)?;
    Ok((sha256_hex(&data) == sha256).then_some(data))
}

fn package(folder: &Path) -> Result<File, Refusal> {
    open(folder, &folder.join(PACKAGE))
}

fn open(folder: &Path, file: &Path) -> Result<File, Refusal> {
    let gone = || {
        Refusal::new(
            HARNESS_MOVE_PACKAGE_GONE,
            "the move package isn't stored any more",
            None,
        )
    };
    if !private_fs::directory_chain(folder).map_err(unavailable)? {
        return Err(gone());
    }
    private_fs::open_regular(file).map_err(|error| match error.kind() {
        io::ErrorKind::NotFound => gone(),
        _ => unavailable(error),
    })
}

fn read(file: &mut File, expected: Option<u64>, offset: u64, limit: u64) -> Result<Page, Refusal> {
    if !(1..=PAGE_MAX).contains(&limit) {
        return Err(Refusal::invalid("limit"));
    }
    let total = file.metadata().map_err(unavailable)?.len();
    if expected.is_some_and(|expected| expected != total) {
        return Err(unavailable("a file of the move package has another size"));
    }
    // An empty medium has one page, the empty one at 0.
    if offset > total || (offset == total && total > 0) {
        return Err(Refusal::invalid("offset"));
    }
    let mut data = vec![0; (total - offset).min(limit) as usize];
    file.seek(SeekFrom::Start(offset)).map_err(unavailable)?;
    file.read_exact(&mut data).map_err(unavailable)?;
    let end = offset + data.len() as u64;
    Ok(Page {
        offset,
        sha256: sha256_hex(&data),
        data,
        next_offset: (end < total).then_some(end),
    })
}

/// Delete the package in `folder`, also an unfinished one, and leave other files alone. The
/// package file goes first, so a stop in between leaves nothing that can be served. Nothing
/// there is fine.
pub fn remove(folder: &Path) -> Result<(), Refusal> {
    if !private_fs::directory_chain(folder).map_err(unavailable)? {
        return Ok(());
    }
    for name in [PACKAGE, LIST] {
        super::files::remove_file(&folder.join(name)).map_err(unavailable)?;
    }
    for child in fs::read_dir(folder).map_err(unavailable)? {
        let child = child.map_err(unavailable)?;
        let name = child.file_name();
        let ours = name == MEDIA
            || name
                .to_str()
                .and_then(|name| name.strip_prefix("spool-"))
                .is_some_and(|id| uuid::Uuid::parse_str(id).is_ok());
        // A link in the folder's place is refused, not followed.
        if ours && private_fs::directory_chain(&child.path()).map_err(unavailable)? {
            fs::remove_dir_all(child.path()).map_err(unavailable)?;
        }
    }
    Ok(())
}
