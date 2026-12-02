//! A private snapshot of a fork's base. One JSON metadata line precedes the request
//! body, which is stored verbatim, not parsed or rendered again.
use super::{ForkBase, KeptRequest};
use crate::claude_code::gateway::credential::Account;
use hyper::header::{HeaderMap, HeaderName, HeaderValue};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{
    fs::File,
    io::{self, BufRead, BufReader, BufWriter, Read, Write},
    path::Path,
    sync::Arc,
};

#[derive(Serialize, Deserialize)]
struct Metadata {
    headers: Vec<(String, Vec<u8>)>,
    path: String,
    model: String,
    sent_at_ms: u64,
    account: Account,
    generation: Option<u64>,
    answer: Option<Vec<Value>>,
    body_len: usize,
}

impl ForkBase {
    /// Publish only a complete base, with mode 0600 or an owner-only ACL.
    pub(crate) fn save(&self, path: &Path) -> io::Result<()> {
        let request = &self.request;
        let metadata = Metadata {
            headers: request
                .headers
                .iter()
                .map(|(name, value)| (name.to_string(), value.as_bytes().to_vec()))
                .collect(),
            path: request.path.clone(),
            model: request.model.clone(),
            sent_at_ms: request.sent_at_ms,
            account: request.account.clone(),
            generation: request.generation,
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
        file.persist(path)?;
        #[cfg(unix)]
        if let Err(error) = File::open(dir).and_then(|dir| dir.sync_all()) {
            let _ = std::fs::remove_file(path);
            return Err(error);
        }
        Ok(())
    }

    pub(crate) fn load(path: &Path) -> io::Result<Self> {
        let mut file = BufReader::new(File::open(path)?);
        let mut line = Vec::new();
        file.read_until(b'\n', &mut line)?;
        let metadata: Metadata = serde_json::from_slice(&line)?;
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
                .with_generation(metadata.generation),
            ),
            answer: metadata.answer,
        })
    }
}
