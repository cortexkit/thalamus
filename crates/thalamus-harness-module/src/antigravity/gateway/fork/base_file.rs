//! A private snapshot of a fork's base ([`crate::fork_base_file`]), and the fork's own
//! answers beside it. Both live in the chat's folder, so a fork outlives a module restart.
use super::{ForkBase, KeptBase};
use crate::antigravity::gateway::Account;
use crate::catalog_trust::Held;
use crate::fork_base_file;
use hyper::header::HeaderValue;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{collections::BTreeMap, io, path::Path};

#[derive(Serialize, Deserialize)]
struct Metadata {
    head: String,
    fork_id: String,
    user_agent: Option<Vec<u8>>,
    model: String,
    route_id: String,
    account_id: String,
    credential_id: String,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    paid_credits: bool,
    generation: Option<u64>,
    has_provider: bool,
    catalog: Held,
    answer: Option<Value>,
    body_len: usize,
}

impl KeptBase {
    /// Publish the base with mode 0600 or an owner-only ACL. `before_publish` runs once
    /// the file is written, before it has its name.
    pub(super) fn save(
        &self,
        path: &Path,
        head: &str,
        fork_id: &str,
        before_publish: impl FnOnce(),
    ) -> io::Result<()> {
        let request = &self.request;
        let body = request.body.whole();
        let metadata = Metadata {
            head: head.to_owned(),
            fork_id: fork_id.to_owned(),
            user_agent: request
                .user_agent
                .as_ref()
                .map(|agent| agent.as_bytes().to_vec()),
            model: request.model.clone(),
            route_id: request.route_id.clone(),
            account_id: request.account.account_id.clone(),
            credential_id: request.account.credential_id.clone(),
            paid_credits: request.account.paid_credits,
            generation: request.generation,
            has_provider: request.has_provider,
            catalog: request.catalog.clone(),
            answer: self.answer.clone(),
            body_len: body.len(),
        };
        fork_base_file::publish(path, &metadata, &body, before_publish)
    }
}

impl ForkBase {
    /// The base saved at `path`. Its body stays the text it was saved as: a number read and
    /// written again could come out as another one, and end the cached prefix there.
    pub(crate) fn load(path: &Path, head: &str, fork_id: &str) -> io::Result<Self> {
        let (saved, body) = fork_base_file::read(path, |saved: &Metadata| saved.body_len)?;
        if saved.head != head || saved.fork_id != fork_id {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "base belongs to a different head or fork",
            ));
        }
        Ok(Self {
            body: String::from_utf8(body).map_err(io::Error::other)?,
            answer: saved.answer,
            user_agent: saved
                .user_agent
                .map(|agent| HeaderValue::from_bytes(&agent))
                .transpose()
                .map_err(io::Error::other)?,
            model: saved.model,
            route_id: saved.route_id,
            account: Account {
                account_id: saved.account_id,
                credential_id: saved.credential_id,
                paid_credits: saved.paid_credits,
            },
            generation: saved.generation,
            has_provider: saved.has_provider,
            catalog: saved.catalog,
        })
    }
}

/// A fork's answers by the id of their question, each as an item with its thinking. The
/// base says whether a request repeats that ([`super::repeated`]).
pub(crate) type Answers = BTreeMap<String, Value>;

/// The answers saved at `path`, none when there is no file.
pub(crate) fn load_answers(path: &Path) -> io::Result<Answers> {
    match fork_base_file::read(path, |_: &Answers| 0) {
        Ok((answers, _)) => Ok(answers),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(Answers::new()),
        Err(error) => Err(error),
    }
}

pub(crate) fn save_answers(path: &Path, answers: &Answers) -> io::Result<()> {
    fork_base_file::replace(path, answers, b"")
}
