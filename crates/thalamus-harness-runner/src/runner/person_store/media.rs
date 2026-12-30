use super::{layout::Layout, projection::Failure, MediaError};
use base64::{engine::general_purpose::STANDARD, Engine};
use rusqlite::{Connection, OptionalExtension};
use std::{io, path::Path};

/// Only OpenCode's fixed hash names are paths, never arbitrary URIs from stored rows.
fn hash(uri: &str) -> Option<&str> {
    let hash = uri.strip_prefix("media:")?;
    (hash.len() == 64
        && hash
            .bytes()
            .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f')))
    .then_some(hash)
}

pub(super) fn base64(
    conn: &Connection,
    layout: &Layout,
    uri: &str,
) -> Result<Option<String>, Failure> {
    let media_error = |code| {
        Failure::Media(MediaError {
            code,
            reference: uri.to_owned(),
        })
    };
    let hash = hash(uri).ok_or_else(|| media_error("opencode_media_ref_invalid"))?;
    let mut external = false;
    if let Some(directory) = &layout.blob_dir {
        external = conn
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM blob_v2 WHERE hash=?1)",
                [hash],
                |row| row.get(0),
            )
            .map_err(|error| Failure::Storage(error.into()))?;
        if external {
            if let Ok(bytes) = read_blob(directory, hash) {
                return Ok(Some(STANDARD.encode(bytes)));
            }
        }
    }
    if layout.legacy_blob {
        let bytes: Option<Vec<u8>> = conn
            .query_row("SELECT data FROM blob WHERE hash=?1", [hash], |row| {
                row.get(0)
            })
            .optional()
            .map_err(|error| Failure::Storage(error.into()))?;
        if let Some(bytes) = bytes {
            return Ok(Some(STANDARD.encode(bytes)));
        }
    }
    if external {
        Err(media_error("opencode_media_file_unavailable"))
    } else {
        Ok(None)
    }
}

#[cfg(unix)]
fn read_blob(directory: &Path, hash: &str) -> io::Result<Vec<u8>> {
    use rustix::fs::{open, openat, statat, AtFlags, FileType, Mode, OFlags};
    use std::{fs::File, io::Read, os::unix::fs::MetadataExt};
    let uid = thalamus_harness::process_identity::current_uid().map_err(io::Error::other)?;
    let dir_flags = OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC;
    let directory = open(directory, dir_flags, Mode::empty())?;
    let checked = statat(&directory, hash, AtFlags::SYMLINK_NOFOLLOW)?;
    if FileType::from_raw_mode(checked.st_mode) != FileType::RegularFile || checked.st_uid != uid {
        return Err(io::Error::other(
            "not a regular blob file of the current user",
        ));
    }
    // The name is a single checked component. Open it relative to the already open
    // directory and check the resulting handle in case the entry was replaced.
    let flags = OFlags::RDONLY | OFlags::NONBLOCK | OFlags::NOFOLLOW | OFlags::CLOEXEC;
    let mut file = File::from(openat(&directory, hash, flags, Mode::empty())?);
    let metadata = file.metadata()?;
    if !metadata.is_file() || metadata.uid() != uid {
        return Err(io::Error::other(
            "not a regular blob file of the current user",
        ));
    }
    let mut bytes = Vec::new();
    file.read_to_end(&mut bytes)?;
    Ok(bytes)
}

#[cfg(windows)]
fn read_blob(directory: &Path, hash: &str) -> io::Result<Vec<u8>> {
    use std::io::Read;
    use thalamus_harness_support::private_fs::{directory_chain, open_regular};
    // Std can reject reparse points along the path and at the final open, but
    // cannot pin the validated directory across that open or verify the file owner.
    if !directory_chain(directory)? {
        return Err(io::Error::new(
            io::ErrorKind::NotFound,
            "blob directory is missing",
        ));
    }
    let mut file = open_regular(&directory.join(hash))?;
    let mut bytes = Vec::new();
    file.read_to_end(&mut bytes)?;
    Ok(bytes)
}

#[cfg(not(any(unix, windows)))]
fn read_blob(_: &Path, _: &str) -> io::Result<Vec<u8>> {
    // Refuse rather than following a possibly substituted directory on platforms
    // where this reader does not have a safe directory-relative open.
    Err(io::Error::new(
        io::ErrorKind::Unsupported,
        "filesystem blob reading is not available",
    ))
}

pub(super) fn unavailable(mime: &str, name: Option<&str>) -> String {
    match name {
        Some(name) => format!("[media unavailable: {name} ({mime})]"),
        None => format!("[media unavailable: {mime}]"),
    }
}
