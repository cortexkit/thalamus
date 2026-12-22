//! A private snapshot of a fork's base. One JSON metadata line precedes the request
//! body, which is stored verbatim, not parsed or rendered again.
use super::{ForkBase, KeptRequest};
use crate::catalog_trust::Held;
use crate::claude_code::gateway::credential::Account;
use hyper::header::{HeaderMap, HeaderName, HeaderValue};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{
    fs::{File, OpenOptions},
    io::{self, BufRead, BufReader, BufWriter, Read, Write},
    path::Path,
    sync::Arc,
};

#[derive(Serialize, Deserialize)]
struct Metadata {
    head: String,
    fork_id: String,
    headers: Vec<(String, Vec<u8>)>,
    path: String,
    model: String,
    sent_at_ms: u64,
    account: Account,
    generation: Option<u64>,
    /// Absent in a file an older build saved.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    catalog: Option<Held>,
    answer: Option<Vec<Value>>,
    body_len: usize,
}

impl ForkBase {
    /// Publish only a complete base, with mode 0600 or an owner-only ACL.
    pub(super) fn save(
        &self,
        path: &Path,
        head: &str,
        fork_id: &str,
        before_publish: impl FnOnce(),
    ) -> io::Result<()> {
        let request = &self.request;
        let metadata = Metadata {
            head: head.to_owned(),
            fork_id: fork_id.to_owned(),
            headers: request
                .replay_headers
                .iter()
                .map(|(name, value)| (name.to_string(), value.as_bytes().to_vec()))
                .collect(),
            path: request.path.clone(),
            model: request.model.clone(),
            sent_at_ms: request.sent_at_ms,
            account: request.account.clone(),
            generation: request.generation,
            catalog: Some(request.catalog.clone()),
            answer: self.answer.clone(),
            body_len: request.body.len(),
        };
        let dir = path
            .parent()
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "no session folder"))?;
        let mut file = crate::private_fs::temp_file_in(dir)?;
        {
            let mut writer = BufWriter::new(&mut file);
            serde_json::to_writer(&mut writer, &metadata)?;
            writer.write_all(b"\n")?;
            writer.write_all(&request.body)?;
            writer.flush()?;
        }
        file.as_file().sync_all()?;
        before_publish();
        file.persist_noclobber(path)?;
        #[cfg(unix)]
        if let Err(error) = File::open(dir).and_then(|dir| dir.sync_all()) {
            let _ = std::fs::remove_file(path);
            return Err(error);
        }
        Ok(())
    }

    pub(crate) fn load(path: &Path, head: &str, fork_id: &str) -> io::Result<Self> {
        let mut file = BufReader::new(open_private(path)?);
        let mut line = Vec::new();
        file.read_until(b'\n', &mut line)?;
        let metadata: Metadata = serde_json::from_slice(&line)?;
        if metadata.head != head || metadata.fork_id != fork_id {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "base belongs to a different head or fork",
            ));
        }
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
                "base body length doesn't match",
            ));
        }
        Ok(Self {
            request: Arc::new(
                KeptRequest::new(
                    body.into(),
                    &headers,
                    &metadata.path,
                    &metadata.model,
                    metadata.sent_at_ms,
                    metadata.account,
                )
                .with_generation(metadata.generation)
                .with_catalog(metadata.catalog.unwrap_or(Held::Data(None))),
            ),
            answer: metadata.answer,
        })
    }
}

/// `path` opened for reading, refused unless it is a regular file only its owner can read
/// (the forks' saved bases, and the saved state of a warming session in `super::warm`).
pub(in crate::claude_code::gateway) fn open_private(path: &Path) -> io::Result<File> {
    let mut options = OpenOptions::new();
    options.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
    }
    #[cfg(windows)]
    {
        use std::os::windows::fs::OpenOptionsExt;
        const FILE_FLAG_OPEN_REPARSE_POINT: u32 = 0x0020_0000;
        options.custom_flags(FILE_FLAG_OPEN_REPARSE_POINT);
    }
    let file = options.open(path)?;
    let metadata = file.metadata()?;
    let private = metadata.is_file();
    #[cfg(unix)]
    let private = {
        use std::os::unix::fs::MetadataExt;
        private
            && metadata.uid() == rustix::process::geteuid().as_raw()
            && metadata.mode() & 0o077 == 0
    };
    #[cfg(windows)]
    let private = {
        use std::os::windows::fs::MetadataExt;
        const FILE_ATTRIBUTE_REPARSE_POINT: u32 = 0x0400;
        private && metadata.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT == 0
    };
    if !private {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "not a private regular file",
        ));
    }
    Ok(file)
}
