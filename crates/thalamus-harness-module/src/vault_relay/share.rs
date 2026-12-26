//! Which listed rows each auth plugin sees. A plugin names itself by its enrollment-name
//! prefix when it asks its host for a client. Each share is what that plugin reads when it
//! is its own vault consumer, decided by fields of the vault's own `credential.list_scoped`
//! rows, never by id spellings.
//!
//! Every share lies inside the `llm-provider` category: a row an operator takes out of it
//! leaves every share. API keys naming the reserved subscription providers `openai`
//! and `anthropic` are in no share. Claustrum-auth reads keys naming exactly one of
//! `openai-platform` and `anthropic-platform`, with no refresh adapter. Gemini API keys
//! (rows naming `google` with the `apikey` method) are also claustrum-auth's, which
//! serves them as `google-platform`; Antigravity logins stay antigravity-auth's.
//!
//! All plugins run in one host process, so the module can't tell them apart: the
//! partition keeps a plugin from reaching another provider's accounts by mistake, and is
//! not a wall between hostile plugins.

use serde::{Deserialize, Serialize};
use std::path::Path;

/// The category every share lies inside: the one `reserved:thalamus-harness` reads.
pub const CATEGORY: &str = "llm-provider";

/// Provider ids only the dedicated plugins serve; claustrum-auth leaves rows naming them,
/// except [`GEMINI_API`]'s API keys.
const RESERVED_PROVIDER_IDS: &[&str] = &["openai", "openai-codex", "anthropic", "google"];

const PLATFORM_PROVIDER_IDS: &[&str] = &["openai-platform", "anthropic-platform"];

/// The reserved provider whose API-key rows are claustrum-auth's: Google's Gemini API.
const GEMINI_API: &str = "google";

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

    /// Whether `row`, one of this plugin's share, signs in to `provider`, a provider of
    /// OpenCode's. The API-key plugin serves many providers and each key names its own; every
    /// other plugin serves one.
    pub(crate) fn signs_in(self, row: &Row, provider: &str) -> bool {
        let provider = crate::runner::provider_names::fleet_provider(provider);
        row.state.as_deref() != Some("retired")
            && (self != Self::Claustrum || row.provider_ids.iter().any(|id| id == provider))
    }

    /// Whether `row` is in this plugin's share.
    pub fn shares(self, row: &Row) -> bool {
        if !row.categories.iter().any(|category| category == CATEGORY) {
            return false;
        }
        let adapter = row.refresh_adapter.as_deref();
        let method = row.auth_method.as_deref();
        // A platform row must not fall through to a subscription share, even if it
        // has subscription metadata or also names a subscription provider.
        if row
            .provider_ids
            .iter()
            .any(|id| PLATFORM_PROVIDER_IDS.contains(&id.as_str()))
        {
            return self == Self::Claustrum
                && row.credential_type == "apikey"
                && method == Some("apikey")
                && adapter.is_none()
                && row.provider_ids.len() == 1;
        }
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
            // row classifier; the host-specific part stays in the plugin. Of the reserved
            // providers it reads only Gemini API keys.
            Self::Claustrum => {
                let Some(method) = method else {
                    return false;
                };
                method != "chatgpt"
                    && method != "antigravity"
                    && !(method == "oauth" && adapter == Some("anthropic"))
                    && row.provider_ids.iter().all(|id| {
                        !RESERVED_PROVIDER_IDS.contains(&id.as_str())
                            || (id == GEMINI_API && method == "apikey")
                    })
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
    pub email: Option<serde_json::Value>,
    #[serde(default)]
    pub state: Option<String>,
    #[serde(default)]
    pub condition: Option<serde_json::Value>,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn row(
        id: &str,
        method: Option<&str>,
        kind: &str,
        adapter: Option<&str>,
        providers: &[&str],
    ) -> Row {
        Row {
            id: id.into(),
            categories: vec![CATEGORY.into()],
            credential_type: kind.into(),
            refresh_adapter: adapter.map(str::to_owned),
            auth_method: method.map(str::to_owned),
            provider_ids: providers.iter().map(|id| (*id).to_owned()).collect(),
            ..Row::default()
        }
    }

    fn sharers(row: &Row) -> Vec<Plugin> {
        Plugin::ALL
            .into_iter()
            .filter(|plugin| plugin.shares(row))
            .collect()
    }

    #[test]
    fn share_gives_claustrum_auth_google_api_keys_by_row_fields_not_by_id() {
        // Ids that don't spell the provider: membership follows the fields alone.
        for id in ["apikey:google", "gemini-key-7"] {
            let key = row(id, Some("apikey"), "apikey", None, &["google"]);
            assert_eq!(sharers(&key), [Plugin::Claustrum], "{id}");
        }
        // An Antigravity login, even one naming `google`, stays antigravity-auth's.
        for providers in [&["google-antigravity"][..], &["google"]] {
            let login = row(
                "antigravity:google",
                Some("antigravity"),
                "oauth",
                Some("antigravity"),
                providers,
            );
            assert_eq!(sharers(&login), [Plugin::Antigravity]);
        }
        // A Google row with another method, or an API key that also names another
        // reserved provider, is in no plugin's share.
        let oauth = row("oauth:google", Some("oauth"), "oauth", None, &["google"]);
        assert!(sharers(&oauth).is_empty());
        let mixed = row(
            "apikey:mixed",
            Some("apikey"),
            "apikey",
            None,
            &["google", "openai"],
        );
        assert!(sharers(&mixed).is_empty());
        // Outside the category, a Gemini key is in no share.
        let mut outside = row("apikey:google", Some("apikey"), "apikey", None, &["google"]);
        outside.categories = vec!["anthropic-native".into()];
        assert!(sharers(&outside).is_empty());
    }

    #[test]
    fn share_keeps_other_reserved_api_keys_and_subscriptions_where_they_were() {
        for providers in [&["openai"][..], &["anthropic"], &["openai-codex"]] {
            let key = row(
                &format!("apikey:{}", providers[0]),
                Some("apikey"),
                "apikey",
                None,
                providers,
            );
            assert!(sharers(&key).is_empty(), "{providers:?}");
        }
        let claude = row(
            "oauth:anthropic",
            Some("oauth"),
            "oauth",
            Some("anthropic"),
            &["anthropic"],
        );
        assert_eq!(sharers(&claude), [Plugin::Anthropic]);
        let chatgpt = row(
            "chatgpt:openai",
            Some("chatgpt"),
            "oauth",
            Some("openai"),
            &[],
        );
        assert_eq!(sharers(&chatgpt), [Plugin::OpenAi]);
        let other = row(
            "apikey:deepseek",
            Some("apikey"),
            "apikey",
            None,
            &["deepseek"],
        );
        assert_eq!(sharers(&other), [Plugin::Claustrum]);
    }

    #[test]
    fn share_gives_only_claustrum_auth_the_exact_paid_platform_keys() {
        for (provider, id) in [
            ("openai-platform", "apikey:openai"),
            ("anthropic-platform", "apikey:anthropic"),
        ] {
            for id in [id, "unrelated-selector"] {
                let key = row(id, Some("apikey"), "apikey", None, &[provider]);
                assert_eq!(sharers(&key), [Plugin::Claustrum], "{provider}: {id}");
            }
        }
    }

    #[test]
    fn share_rejects_malformed_platform_rows_even_with_subscription_metadata() {
        for provider in ["openai-platform", "anthropic-platform"] {
            let id = "apikey:platform";
            let mut outside = row(id, Some("apikey"), "apikey", None, &[provider]);
            outside.categories = vec!["anthropic-native".into()];
            let malformed = [
                outside,
                row(id, Some("apikey"), "admin_key", None, &[provider]),
                row(id, Some("admin"), "apikey", None, &[provider]),
                row(id, Some("gateway"), "apikey", None, &[provider]),
                row(id, None, "apikey", None, &[provider]),
                row(id, Some("apikey"), "apikey", Some(""), &[provider]),
                row(id, Some("chatgpt"), "oauth", Some("openai"), &[provider]),
                row(id, Some("oauth"), "oauth", Some("anthropic"), &[provider]),
                row(
                    id,
                    Some("antigravity"),
                    "oauth",
                    Some("antigravity"),
                    &[provider],
                ),
                row(id, Some("apikey"), "apikey", None, &[provider, provider]),
                row(id, Some("apikey"), "apikey", None, &["openai", provider]),
                row(
                    id,
                    Some("apikey"),
                    "apikey",
                    None,
                    &[provider, "openrouter"],
                ),
            ];
            for row in malformed {
                assert!(sharers(&row).is_empty(), "{row:?}");
            }
        }
        let mixed = row(
            "apikey:openai",
            Some("apikey"),
            "apikey",
            None,
            &["openai-platform", "anthropic-platform"],
        );
        assert!(sharers(&mixed).is_empty());
    }
}
