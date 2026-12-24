//! A private snapshot of a fork's base ([`crate::fork_base_file`]). The request body is
//! stored verbatim, not parsed or rendered again.
use super::{ForkBase, KeptRequest};
use crate::catalog_trust::Held;
use crate::claude_code::gateway::credential::Account;
use crate::fork_base_file;
pub(in crate::claude_code::gateway) use crate::fork_base_file::open_private;
use hyper::header::{HeaderMap, HeaderName, HeaderValue};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{io, path::Path, sync::Arc};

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
        fork_base_file::publish(path, &metadata, &request.body.whole(), before_publish)
    }

    pub(crate) fn load(path: &Path, head: &str, fork_id: &str) -> io::Result<Self> {
        let (metadata, body) = fork_base_file::read(path, |saved: &Metadata| saved.body_len)?;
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
