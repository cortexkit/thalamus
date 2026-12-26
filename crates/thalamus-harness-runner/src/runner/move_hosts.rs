//! Host operations and native record formats used by the runner's harness moves.

use super::{host::ModelsUnknown, store::harness_content::ContentLocator, Refusal};
use crate::management::OpenModel;
use serde_json::Value;
use std::{
    fs::File,
    path::{Path, PathBuf},
    time::Duration,
};
use tokio::sync::watch;
use uuid::Uuid;

pub struct OpenCodeMove<'a> {
    pub native: String,
    pub folder: &'a str,
    /// The marker the import holds. A move whose messages all stay in use writes none, and
    /// its import is then recognised by its newest message.
    pub marker: Option<String>,
    pub cut: &'a str,
    pub tail: &'a str,
    /// The digest of the newest message, and the part numbers it covers.
    pub tail_digest: Option<&'a cortexkit_role_compaction::Digest>,
    pub tail_numbers: Option<(u64, u64)>,
    pub checkpoint: u64,
    pub import_may_have_reached_host: bool,
}

pub type BeforeImport<'a> = Box<dyn FnOnce() -> Result<(), Refusal> + Send + 'a>;

pub struct ScenarioCopy {
    pub id: String,
    pub messages: u64,
    pub through: u64,
    pub content: Option<ContentLocator>,
}

/// One step of a moved chat as the destination writes it into Antigravity's own history:
/// a prompt, a model reply with its calls, or one call's result. The staged file holds one
/// per line, oldest first; the Antigravity host encodes each as the agent stores it.
#[derive(Clone, Debug, PartialEq, serde::Deserialize, serde::Serialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum AntigravityStep {
    Prompt {
        text: String,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        media: Vec<AntigravityMedia>,
        at_ms: u64,
    },
    Model {
        text: String,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        calls: Vec<AntigravityCall>,
        at_ms: u64,
    },
    Tool {
        call: AntigravityCall,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        output: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        error: Option<String>,
        /// The pictures of a result, in the order the tool gave them.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        media: Vec<AntigravityMedia>,
        at_ms: u64,
    },
}

/// A call as Antigravity names it: plan tools carry the agent's `mcp_thalamus_` prefix.
#[derive(Clone, Debug, PartialEq, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct AntigravityCall {
    pub id: String,
    pub name: String,
    pub args: Value,
}

/// Inline media of a moved prompt or result, `data` in standard base64.
#[derive(Clone, Debug, PartialEq, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct AntigravityMedia {
    pub mime: String,
    pub data: String,
}

/// Tells work that it isn't wanted any more, which it is once the sender is dropped.
#[derive(Clone)]
pub struct Stop(watch::Receiver<()>);

impl Stop {
    pub fn new() -> (watch::Sender<()>, Self) {
        let (keep, stop) = watch::channel(());
        (keep, Self(stop))
    }

    pub fn stopped(&self) -> bool {
        self.0.has_changed().is_err()
    }

    pub async fn wait(&self) {
        let mut stop = self.0.clone();
        while stop.changed().await.is_ok() {}
    }
}

/// A database with one chat, as OpenCode 1 stored it, for OpenCode 2 to convert.
pub struct Conversion {
    /// A private folder for everything the conversion writes. The caller deletes it.
    pub folder: PathBuf,
    /// The database, in `folder`. It may be moved within it.
    pub database: PathBuf,
    pub stop: Stop,
    pub limit: Duration,
}

/// Why a conversion gave nothing.
#[derive(Debug)]
pub enum NotConverted {
    Stopped,
    TimedOut,
    /// The reason is for the log and quotes nothing of the chat.
    Failed(String),
    /// OpenCode 2 can't be started at all.
    Refused(Refusal),
}

pub struct ClaudeJournalFormat {
    pub version: &'static str,
    pub line_limit: usize,
    pub move_in_request_source: &'static str,
}

#[async_trait::async_trait]
pub trait MoveHosts: Send + Sync {
    fn has_opencode2(&self) -> bool;

    async fn opencode_limits(
        &self,
        model: &OpenModel,
        directory: &str,
    ) -> Result<Option<(u64, u64)>, ModelsUnknown>;

    async fn import_opencode(
        &self,
        file: File,
        target: &OpenCodeMove<'_>,
        before_send: BeforeImport<'_>,
    ) -> Result<(), Refusal>;

    async fn abort_opencode(&self, target: &OpenCodeMove<'_>) -> Result<(), Refusal>;

    fn hydrate_opencode(&self, message: &str, parts: &[String]) -> Result<String, crate::Error>;
    /// Fetch session info (not its messages), or `None` if the session does not exist.
    async fn opencode_session(&self, native: &str) -> Result<Option<Value>, Refusal>;
    /// Check whether rows from a previous import could still own its message IDs.
    async fn import_destination_has_rows(&self, _native: &str) -> Result<bool, Refusal> {
        Err(Refusal::new(
            "host_unavailable",
            "the import destination is unavailable",
            None,
        ))
    }
    async fn delete_import_destination(&self, _native: &str) -> Result<(), Refusal> {
        Err(Refusal::new(
            "host_unavailable",
            "the import destination is unavailable",
            None,
        ))
    }
    async fn install_opencode(&self, body: File, bytes: u64) -> Result<Value, Refusal>;
    /// Check the installed model entries against the sealed ranges in order. Runs on a
    /// blocking worker; a refusal leaves the prepared claim available to its owner.
    fn verify_opencode_messages(
        &self,
        native: &str,
        expected: &crate::neutral::mapping::MessageRanges,
    ) -> Result<(), Refusal>;
    /// Have OpenCode 2 convert the chat, and answer the path of the converted database.
    /// Whatever the answer, the program that was started for it has ended by then.
    async fn convert_opencode(&self, _: Conversion) -> Result<PathBuf, NotConverted> {
        Err(NotConverted::Refused(Refusal::new(
            "host_unavailable",
            "OpenCode 2 is not configured",
            None,
        )))
    }
    fn import_pi_path(&self, data: &Path, reference: &str) -> std::io::Result<PathBuf>;
    fn import_pi_host_paths(
        &self,
        data: &Path,
        reference: &str,
    ) -> std::io::Result<super::host::PrivateHostPaths>;
    fn import_pi_rows(&self, path: &Path, native: &str) -> std::io::Result<Vec<Value>>;
    /// The header of the Pi session journal at `path`, as Pi reads it; `None` when the file
    /// was read and holds no header.
    fn pi_header(&self, path: &Path) -> std::io::Result<Option<Value>>;

    async fn copy_opencode_scenario(
        &self,
        source: Option<&ContentLocator>,
        native: &str,
    ) -> Result<ScenarioCopy, (&'static str, String)>;

    fn opencode_default_agent(&self) -> &'static str;
    fn claude_limits(&self, model: &OpenModel) -> Option<(u64, u64)>;
    fn claude_session_file(&self, folder: &Path, project: &Path, session: Uuid) -> PathBuf;
    fn claude_journal_format(&self) -> ClaudeJournalFormat;
    fn claude_message_hash(&self, message: &Value) -> String;
    fn claude_transcript_message(
        &self,
        mid: &str,
        role: &str,
        message: &Value,
        created: Option<u64>,
    ) -> Value;
    fn claude_marker_text(&self, id: &str, checkpoint: u64) -> String;
    fn claude_boundary_rows(&self, marker: String) -> [String; 4];
    fn claude_model_tool_name<'a>(&self, name: &'a str) -> Option<&'a str>;
    /// Whether the Claude Code session file at `path` holds a reply the model wrote.
    fn claude_has_model_reply(&self, path: &Path) -> Result<bool, String>;

    /// Whether the Antigravity host runs, so a chat can move onto it.
    fn has_antigravity(&self) -> bool {
        false
    }

    /// The context window and output limit Antigravity reports for `model`.
    fn antigravity_limits(&self, _model: &OpenModel) -> Option<(u64, u64)> {
        None
    }

    /// Create the moved chat's Antigravity conversation under the id `id`, in its own
    /// private folder, holding the staged `steps` ([`AntigravityStep`], one per line).
    /// Repeating it for the same id starts the conversation over.
    async fn publish_antigravity(
        &self,
        _id: Uuid,
        _model: &OpenModel,
        _steps: File,
    ) -> Result<(), Refusal> {
        Err(Refusal::new(
            "unavailable",
            "the Antigravity host is not enabled",
            None,
        ))
    }

    /// Remove the conversation [`Self::publish_antigravity`] created for `id`, if any.
    async fn abort_antigravity(&self, _id: Uuid) -> Result<(), Refusal> {
        Ok(())
    }

    /// The context window and output limit Pi's catalog gives `model`, `None` for a model it
    /// doesn't list.
    fn pi_limits(&self, _model: &OpenModel) -> Result<Option<(u64, u64)>, ModelsUnknown> {
        Err(ModelsUnknown::Unavailable)
    }

    /// Wait until no Pi runs on the journal that a move published for session `reference`, so
    /// that it can be deleted. Refused while one might.
    async fn settle_pi(&self, _data: &Path, _reference: &str) -> Result<(), Refusal> {
        Ok(())
    }

    /// Forget what a start of session `reference` that failed has recorded about its journal,
    /// which the move has deleted.
    fn forget_pi(&self, _data: &Path, _reference: &str) -> Result<(), String> {
        Ok(())
    }
}
