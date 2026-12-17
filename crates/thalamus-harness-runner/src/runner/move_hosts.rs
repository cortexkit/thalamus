//! Host operations and native record formats used by the runner's harness moves.

use super::{host::ModelsUnknown, store::harness_content::ContentLocator, Refusal};
use crate::management::OpenModel;
use serde_json::Value;
use std::{
    fs::File,
    path::{Path, PathBuf},
};
use uuid::Uuid;

pub struct OpenCodeMove<'a> {
    pub native: String,
    pub folder: &'a str,
    pub marker: String,
    pub cut: &'a str,
    pub tail: &'a str,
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
    async fn install_opencode(&self, body: File, bytes: u64) -> Result<Value, Refusal>;
    fn import_pi_path(&self, data: &Path, reference: &str) -> std::io::Result<PathBuf>;
    fn import_pi_host_paths(
        &self,
        data: &Path,
        reference: &str,
    ) -> std::io::Result<super::host::PrivateHostPaths>;
    fn import_pi_rows(&self, path: &Path, native: &str) -> Result<Vec<Value>, String>;
    /// The header of the Pi session journal at `path`, as Pi reads it; `None` when the file
    /// holds no readable header.
    fn pi_header(&self, path: &Path) -> Option<Value>;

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
}
