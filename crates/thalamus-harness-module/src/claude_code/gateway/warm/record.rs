//! A warming session's saved state, which lets a module start resume its warming: one JSON
//! line (the session, its [`Clock`], and the request's path, model, account and headers,
//! without the credential), then the request body exactly as it was sent. The file sits in
//! the session's own folder, only its owner can read it, and it is replaced whole or not
//! at all.
use super::Clock;
use crate::catalog_trust::Held;
use crate::claude_code::gateway::{
    credential::Account, fork::base_file::open_private, kept::KeptRequest,
};
use hyper::header::{HeaderMap, HeaderName, HeaderValue};
use serde::{Deserialize, Serialize};
use std::{
    fs,
    io::{self, BufRead, BufReader, BufWriter, Read, Write},
    path::{Path, PathBuf},
};

/// The file's name in a session's folder.
pub(super) const FILE: &str = "keep-warm-v1";

#[derive(Serialize, Deserialize)]
struct Metadata {
    session_ref: String,
    clock: Clock,
    headers: Vec<(String, Vec<u8>)>,
    path: String,
    model: String,
    sent_at_ms: u64,
    account: Account,
    /// Absent in a file an older build saved.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    catalog: Option<Held>,
    body_len: usize,
}

/// Save `request` and `clock` as session `session_ref`'s warming state in its folder `dir`.
pub(super) fn save(
    dir: &Path,
    session_ref: &str,
    request: &KeptRequest,
    clock: &Clock,
) -> io::Result<()> {
    let metadata = Metadata {
        session_ref: session_ref.to_owned(),
        clock: clock.clone(),
        headers: request
            .replay_headers
            .iter()
            .map(|(name, value)| (name.to_string(), value.as_bytes().to_vec()))
            .collect(),
        path: request.path.clone(),
        model: request.model.clone(),
        sent_at_ms: request.sent_at_ms,
        account: request.account.clone(),
        catalog: Some(request.catalog.clone()),
        body_len: request.body.len(),
    };
    let mut file = crate::private_fs::temp_file_in(dir)?;
    {
        let mut writer = BufWriter::new(&mut file);
        serde_json::to_writer(&mut writer, &metadata)?;
        writer.write_all(b"\n")?;
        writer.write_all(&request.body.whole())?;
        writer.flush()?;
    }
    file.as_file().sync_all()?;
    file.persist(dir.join(FILE)).map_err(|error| error.error)?;
    Ok(())
}

/// The session, request and clock saved at `path`.
pub(super) fn load(path: &Path) -> io::Result<(String, KeptRequest, Clock)> {
    let mut file = BufReader::new(open_private(path)?);
    let metadata = metadata(&mut file)?;
    let mut headers = HeaderMap::new();
    for (name, value) in metadata.headers {
        let name = HeaderName::from_bytes(name.as_bytes()).map_err(io::Error::other)?;
        let value = HeaderValue::from_bytes(&value).map_err(io::Error::other)?;
        headers.try_append(name, value).map_err(io::Error::other)?;
    }
    let mut body = Vec::new();
    file.read_to_end(&mut body)?;
    if body.len() != metadata.body_len {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "the saved request's length doesn't match",
        ));
    }
    let request = KeptRequest::new(
        body.into(),
        &headers,
        &metadata.path,
        &metadata.model,
        metadata.sent_at_ms,
        metadata.account,
    )
    .with_catalog(metadata.catalog.unwrap_or(Held::Data(None)));
    Ok((metadata.session_ref, request, metadata.clock))
}

pub(super) fn session(path: &Path) -> io::Result<String> {
    Ok(metadata(&mut BufReader::new(open_private(path)?))?.session_ref)
}

fn metadata(file: &mut impl BufRead) -> io::Result<Metadata> {
    let mut line = Vec::new();
    file.read_until(b'\n', &mut line)?;
    Ok(serde_json::from_slice(&line)?)
}

/// Delete the warming state saved in the session folder `dir`, if any.
pub(super) fn remove(dir: &Path) {
    remove_file(&dir.join(FILE));
}

pub(super) fn remove_file(path: &Path) {
    if let Err(error) = delete(path) {
        tracing::warn!(target: "claude_code", path = %path.display(), %error,
            "a saved warming state could not be deleted");
    }
}

/// Delete the saved state `path`; one that is already gone is no error.
pub(super) fn delete(path: &Path) -> io::Result<()> {
    gone_is_none(fs::remove_file(path)).map(drop)
}

fn gone_is_none<T>(result: io::Result<T>) -> io::Result<Option<T>> {
    match result {
        Ok(found) => Ok(Some(found)),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error),
    }
}

/// Every warming state saved in a session folder under `root`, with an error for each folder
/// that can't be searched. Folders reached through a link are left out.
pub(super) fn find(root: &Path) -> io::Result<Vec<io::Result<PathBuf>>> {
    let entries = gone_is_none(fs::read_dir(root))?;
    let saved = |entry: io::Result<fs::DirEntry>| {
        let entry = entry?;
        let path = entry.path().join(FILE);
        let found =
            entry.file_type()?.is_dir() && gone_is_none(fs::symlink_metadata(&path))?.is_some();
        Ok(found.then_some(path))
    };
    let entries = entries.into_iter().flatten();
    Ok(entries
        .filter_map(|entry| saved(entry).transpose())
        .collect())
}
