//! Which listed rows each auth plugin sees. A plugin names itself by its enrollment-name
//! prefix when it asks its host for a client. Each share is what that plugin reads when it
//! is its own vault consumer, decided by fields of the vault's own `credential.list_scoped`
//! rows, never by id spellings.
//!
//! Every share lies inside the `llm-provider` category: a row an operator takes out of it
//! leaves every share. A reserved API key no plugin reads today (`anthropic-platform`
//! keys, `apikey:openai*`, `apikey:google`) is in no share.
//!
//! All plugins run in one host process, so the module can't tell them apart: the
//! partition keeps a plugin from reaching another provider's accounts by mistake, and is
//! not a wall between hostile plugins.

use serde::{Deserialize, Serialize};
use std::path::Path;

/// The category every share lies inside: the one `reserved:thalamus-harness` reads.
pub const CATEGORY: &str = "llm-provider";

/// Provider ids only the dedicated plugins serve; claustrum-auth leaves rows naming them.
const RESERVED_PROVIDER_IDS: &[&str] = &[
    "openai",
    "openai-codex",
    "anthropic",
    "anthropic-platform",
    "google",
];

/// An auth plugin the relay knows.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Deserialize, Serialize, PartialOrd, Ord)]
pub enum Plugin {
    #[serde(rename = "anthropic-auth")]
    Anthropic,
    #[serde(rename = "openai-auth")]
    OpenAi,
    #[serde(rename = "antigravity-auth")]
    Antigravity,
    #[serde(rename = "claustrum-auth")]
    Claustrum,
}

impl Plugin {
    pub const ALL: [Self; 4] = [
        Self::Anthropic,
        Self::OpenAi,
        Self::Antigravity,
        Self::Claustrum,
    ];

    /// The plugin a host names by `id`, its enrollment-name prefix. Any other id is no
    /// plugin, and its client answers every call `not_found`.
    pub fn from_id(id: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|plugin| plugin.id() == id)
    }

    /// The module grants a share only for a recognizable plugin path. Walk from the
    /// plugin toward its parents and reject paths that name conflicting families.
    pub(crate) fn from_path(path: &Path) -> Option<Self> {
        let mut family = None;
        for component in path
            .components()
            .rev()
            .filter_map(|part| part.as_os_str().to_str())
        {
            for plugin in Self::ALL {
                let id = plugin.id();
                let version = component
                    .strip_prefix(id)
                    .and_then(|rest| rest.strip_prefix('-'));
                if component == id
                    || component.strip_prefix("pi-") == Some(id)
                    || version.is_some_and(is_release_version)
                {
                    if family.is_some_and(|previous| previous != plugin) {
                        return None;
                    }
                    family = Some(plugin);
                }
            }
        }
        family
    }

    pub fn id(self) -> &'static str {
        match self {
            Self::Anthropic => "anthropic-auth",
            Self::OpenAi => "openai-auth",
            Self::Antigravity => "antigravity-auth",
            Self::Claustrum => "claustrum-auth",
        }
    }

    /// Whether `row` is in this plugin's share.
    pub fn shares(self, row: &Row) -> bool {
        if !row.categories.iter().any(|category| category == CATEGORY) {
            return false;
        }
        let adapter = row.refresh_adapter.as_deref();
        let method = row.auth_method.as_deref();
        match self {
            // Claude subscriptions: OAuth rows with the `anthropic` adapter, never an API
            // key.
            Self::Anthropic => row.credential_type == "oauth" && adapter == Some("anthropic"),
            // ChatGPT logins only, never an API key.
            Self::OpenAi => adapter == Some("openai") && method == Some("chatgpt"),
            // Antigravity logins: OAuth rows with the `antigravity` adapter, never the
            // public Gemini API key, which the plugin doesn't serve.
            Self::Antigravity => row.credential_type == "oauth" && adapter == Some("antigravity"),
            // Everything else in the category, by the host-independent part of its own
            // row classifier; the host-specific part stays in the plugin.
            Self::Claustrum => {
                let Some(method) = method else {
                    return false;
                };
                method != "chatgpt"
                    && method != "antigravity"
                    && !(method == "oauth" && adapter == Some("anthropic"))
                    && !row
                        .provider_ids
                        .iter()
                        .any(|id| RESERVED_PROVIDER_IDS.contains(&id.as_str()))
            }
        }
    }
}

fn is_release_version(version: &str) -> bool {
    let version = version.strip_prefix("npm-").unwrap_or(version);
    let core = version.split(['-', '+']).next().unwrap_or_default();
    core.split('.').count() == 3
        && core
            .split('.')
            .all(|part| !part.is_empty() && part.bytes().all(|byte| byte.is_ascii_digit()))
}

/// The share fields of a `credential.list_scoped` row and its optional login condition,
/// under the vault's own wire names. The condition does not affect share membership.
#[derive(Clone, Debug, Default, Deserialize)]
pub struct Row {
    pub id: String,
    #[serde(default)]
    pub categories: Vec<String>,
    #[serde(rename = "type", default)]
    pub credential_type: String,
    #[serde(default)]
    pub refresh_adapter: Option<String>,
    #[serde(default)]
    pub auth_method: Option<String>,
    #[serde(default)]
    pub provider_ids: Vec<String>,
    #[serde(default)]
    pub account_id: Option<String>,
    #[serde(default)]
    pub condition: Option<serde_json::Value>,
}
