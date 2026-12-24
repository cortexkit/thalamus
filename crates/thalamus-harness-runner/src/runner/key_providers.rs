//! The API-key providers that the sign-in plugin claustrum-auth can put a key on requests for.
//!
//! The plugin says so itself in a file, from version 0.7.0 on. For an older one there's a list
//! of what 0.6.7 can do.

use serde::Deserialize;
use std::collections::BTreeMap;

const SCHEMA: &str = "claustrum-auth-providers/v1";

/// Providers of the plugin that no harness lists models of. The model list would wait for them.
const WITHOUT_MODELS: &[&str] = &["typesafe"];

/// What the plugin needs of a model's requests to put a key on them.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
struct Needs {
    /// Kinds of request it can't sign, by the last part of their driver's name: OpenCode calls
    /// `@ai-sdk/google` `@opencode/ai/providers/google` in its own list.
    refused: Vec<String>,
    /// The addresses it sends a key to. Empty for any.
    origins: Vec<String>,
}

impl Needs {
    fn met_by(&self, driver: Option<&str>, address: Option<&str>) -> bool {
        let signed = driver.map_or(self.refused.is_empty(), |driver| {
            !self.refused.iter().any(|kind| kind == last_part(driver))
        });
        let known = |address: &str| {
            self.origins.iter().any(|origin| {
                let rest = address.strip_prefix(origin.as_str());
                rest.is_some_and(|rest| rest.is_empty() || rest.starts_with('/'))
            })
        };
        signed && (self.origins.is_empty() || address.is_none_or(known))
    }
}

fn last_part(driver: &str) -> &str {
    driver.rsplit('/').next().unwrap_or(driver)
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct KeyProviders {
    /// In the plugin's own order.
    names: Vec<String>,
    needs: BTreeMap<String, Needs>,
}

impl KeyProviders {
    /// What claustrum-auth 0.6.7 can do on OpenCode 2.
    pub fn built_in() -> Self {
        let any = Needs::default;
        Self::new([
            ("deepseek", any()),
            ("cerebras", any()),
            ("openrouter", any()),
            ("meta", any()),
            (
                "opencode-go",
                Needs {
                    refused: vec!["google".into(), "google-vertex".into()],
                    ..any()
                },
            ),
            ("ollama-cloud", any()),
            (super::provider_names::GOOGLE_PLATFORM, any()),
            (super::provider_names::OPENAI_PLATFORM, any()),
            (super::provider_names::ANTHROPIC_PLATFORM, any()),
            (
                // Its routers that stay in the US have an address of their own.
                "fireworks-ai",
                Needs {
                    origins: vec!["https://api.fireworks.ai".into()],
                    ..any()
                },
            ),
            ("kimi-code-plan-global", any()),
            ("xai", any()),
            ("inception", any()),
            ("minimax-coding-plan", any()),
            ("synthetic", any()),
        ])
    }

    fn new<'a>(providers: impl IntoIterator<Item = (&'a str, Needs)>) -> Self {
        let mut list = Self {
            names: Vec::new(),
            needs: BTreeMap::new(),
        };
        for (name, needs) in providers {
            if list.needs.insert(name.to_owned(), needs).is_none() {
                list.names.push(name.to_owned());
            }
        }
        list
    }

    /// The providers the plugin's `file` names for OpenCode 2. `None` for a file of another
    /// form.
    pub fn read(file: &[u8]) -> Option<Self> {
        #[derive(Deserialize)]
        struct File {
            schema: String,
            providers: Vec<Row>,
        }
        #[derive(Deserialize)]
        struct Row {
            #[serde(default)]
            credential_ids: Vec<String>,
            #[serde(default)]
            origins: Vec<String>,
            hosts: BTreeMap<String, serde_json::Value>,
        }
        #[derive(Deserialize)]
        struct Host {
            provider: String,
            #[serde(default)]
            models: Models,
        }
        #[derive(Default, Deserialize)]
        struct Models {
            #[serde(default)]
            refused_packages: Vec<String>,
        }
        let file: File = serde_json::from_slice(file).ok()?;
        if file.schema != SCHEMA {
            return None;
        }
        let mut found = Vec::new();
        for row in file.providers {
            let Some(host) = row.hosts.get("opencode2") else {
                continue;
            };
            let host: Host = serde_json::from_value(host.clone()).ok()?;
            // A key that is named by its id alone isn't for CortexKit's own chats.
            if !row.credential_ids.is_empty() || WITHOUT_MODELS.contains(&&*host.provider) {
                continue;
            }
            let refused = host.models.refused_packages.iter();
            let needs = Needs {
                refused: refused.map(|name| last_part(name).to_owned()).collect(),
                origins: row.origins,
            };
            found.push((host.provider, needs));
        }
        let found = found.iter().map(|(name, needs)| (&**name, needs.clone()));
        Some(Self::new(found))
    }

    /// The providers by the names OpenCode has for them.
    pub fn names(&self) -> impl Iterator<Item = &str> {
        self.names.iter().map(String::as_str)
    }

    pub fn has(&self, provider: &str) -> bool {
        self.needs.contains_key(provider)
    }

    /// Whether the plugin puts a key on the requests of a model of `provider` that goes out with
    /// `driver` to `address`, as far as OpenCode tells them.
    pub(crate) fn signs(
        &self,
        provider: &str,
        driver: Option<&str>,
        address: Option<&str>,
    ) -> bool {
        self.needs
            .get(provider)
            .is_some_and(|needs| needs.met_by(driver, address))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const FILE: &str = include_str!(
        "../../../thalamus-harness-module/test-vectors/claustrum-providers-v1/providers.json"
    );

    #[test]
    fn the_plugins_file_replaces_the_built_in_list() {
        let read = KeyProviders::read(FILE.as_bytes()).unwrap();
        // The two that aren't for chats here, and the one the plugin has no OpenCode 2 host for.
        for left_out in ["cline-pass", "typesafe", "opencode"] {
            assert!(!read.has(left_out), "{left_out}");
        }
        let built_in = KeyProviders::built_in();
        for name in built_in.names() {
            assert!(read.has(name), "{name}");
        }
        for (driver, signed) in [
            ("@ai-sdk/google", false),
            ("@opencode/ai/providers/google", false),
            ("@opencode/ai/providers/anthropic", true),
        ] {
            assert_eq!(read.signs("opencode-go", Some(driver), None), signed);
            assert_eq!(built_in.signs("opencode-go", Some(driver), None), signed);
        }
        let us = Some("https://us.api.fireworks.ai/inference/v1");
        assert!(read.signs("fireworks-ai", None, us));
        assert!(!built_in.signs("fireworks-ai", None, us));
        for list in [&read, &built_in] {
            let main = Some("https://api.fireworks.ai/inference/v1/");
            assert!(list.signs("fireworks-ai", None, main) && list.signs("xai", None, None));
            let other = Some("https://api.fireworks.ai.example.com/v1");
            assert!(!list.signs("fireworks-ai", None, other));
        }
    }

    #[test]
    fn a_file_of_another_form_is_not_read_and_new_members_are_ignored() {
        let mut file: serde_json::Value = serde_json::from_str(FILE).unwrap();
        file["later"] = true.into();
        file["providers"][0]["hosts"]["opencode2"]["later"] = 1.into();
        let read = |file: &serde_json::Value| KeyProviders::read(file.to_string().as_bytes());
        assert_eq!(read(&file), KeyProviders::read(FILE.as_bytes()));
        file["schema"] = "claustrum-auth-providers/v2".into();
        assert_eq!(read(&file), None);
        assert_eq!(KeyProviders::read(b""), None);
    }
}
