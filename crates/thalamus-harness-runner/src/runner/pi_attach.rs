use crate::{management::OpenModel, Error};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{future::Future, path::PathBuf};
use thalamus_harness::contract::SessionId;

/// The model and limits reported by the extension when it attaches.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Model {
    #[serde(flatten)]
    pub model: OpenModel,
    pub context_window: u64,
    pub max_output_tokens: Option<u64>,
}

/// Attachment never opens the session file: the runner records it as where the
/// session's entries live and reads them from there when it needs them. The head's plan
/// source selects its persona; the attachment does not specify one.
#[derive(Clone, Debug, Deserialize)]
pub struct OpenRequest {
    pub session_id: String,
    pub session_file: String,
    pub cwd: String,
    pub pi_version: String,
    pub model: Model,
    /// The launch token ties the attach to the RPC pipe of the Pi the module started.
    /// An attach without that token is refused: a Pi the module can't control never
    /// runs as a head.
    #[serde(default)]
    pub launch: Option<String>,
}

impl OpenRequest {
    /// The model the attach reports Pi running, as the session records it.
    pub fn recorded_model(&self) -> Value {
        json!({"provider": self.model.model.provider, "model": self.model.model.id})
    }
}

pub trait PiAttachment: Send + Sync {
    fn check_bind(&self, token: &str, key: &str) -> Result<(), &'static str>;
    fn associate_session_file(&self, key: &str, file: PathBuf);
    fn attach(
        &self,
        key: &str,
        reference: &str,
        session: SessionId,
        model: Model,
    ) -> Result<(), Error>;

    /// Whether the owner of the retired session `reference` has asked for it again, so that
    /// an attach starts it as a new session.
    fn adopting_again(&self, reference: &str) -> bool;

    fn recover_handed(
        &self,
        key: &str,
        session: &SessionId,
        file: PathBuf,
        after: Option<String>,
        shared: impl Fn(&[String]) -> Result<Option<String>, String> + Send,
        unchanged: impl FnOnce() -> Result<(), String> + Send,
    ) -> impl Future<Output = Result<(), String>> + Send;
}
