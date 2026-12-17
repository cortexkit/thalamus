//! Provider names at the boundary between the fleet and a harness's own model registry.
//!
//! Routing and the catalog know a model only by its fleet provider. An auth plugin can
//! register some of those models inside a harness under a provider name of its own, so
//! the runner translates in both directions, the same way on every host: a harness-local
//! name becomes the fleet name before it reaches routing, a run record or a serves list,
//! and a fleet model is selected under the harness-local name only when the harness lists
//! it there and not under the fleet name.

use crate::management::OpenModel;

/// A harness-local provider name for models the fleet knows under another provider.
pub struct Alias {
    /// The provider routing and the catalog know the models by.
    pub fleet: &'static str,
    /// The provider the auth plugin registers the models under inside the harness.
    pub local: &'static str,
    /// Which name a fleet model gets when the harness's model list couldn't be read.
    without_inventory: Fallback,
}

enum Fallback {
    /// The local name, unless the harness is seen running the model under the fleet name.
    Local,
    /// The fleet name, unless the harness is seen running the model under the local name.
    Fleet,
}

/// claustrum-auth's provider for the Gemini API used with an API key, on OpenCode 2 and Pi.
pub const GOOGLE_PLATFORM: &str = "google-platform";

/// OpenAI and Anthropic API-key providers use the same names in the host and in routing.
pub const OPENAI_PLATFORM: &str = "openai-platform";
pub const ANTHROPIC_PLATFORM: &str = "anthropic-platform";

/// Every harness-local provider name the runner translates.
pub const ALIASES: &[Alias] = &[
    // openai-auth registers ChatGPT-login models on Pi as `openai-codex`; Pi's own `openai`
    // provider is the OpenAI API. Without a model list, the ChatGPT login is the likely
    // way a fleet `openai` model runs on Pi.
    Alias {
        fleet: "openai",
        local: "openai-codex",
        without_inventory: Fallback::Local,
    },
    // claustrum-auth registers the Gemini API's models, used with an API key, as
    // `google-platform` on OpenCode 2 and Pi. `google` itself stays antigravity-auth's
    // provider (its `antigravity-*` models), so without a model list a model stays there.
    Alias {
        fleet: "google",
        local: GOOGLE_PLATFORM,
        without_inventory: Fallback::Fleet,
    },
];

/// The wire API a `google` model run with a Gemini API key uses: Google's own Gemini API
/// with an `x-goog-api-key` header, neither Code Assist nor an OpenAI-compatible API. The
/// name is the routing contract's, which the catalog gives `google` API-key models as
/// their `wire.family`.
pub const GOOGLE_API_KEY_WIRE: &str = "google.generate_content";

/// The fleet name of `provider`, a provider name a harness reported.
pub fn fleet_provider(provider: &str) -> &str {
    ALIASES
        .iter()
        .find(|alias| alias.local == provider)
        .map_or(provider, |alias| alias.fleet)
}

/// Replace a harness-local provider name in place with its fleet name.
pub fn normalize_provider(provider: &mut String) {
    let fleet = fleet_provider(provider);
    if fleet != provider.as_str() {
        *provider = fleet.to_owned();
    }
}

/// `model` with its provider's fleet name.
pub fn fleet_model(mut model: OpenModel) -> OpenModel {
    normalize_provider(&mut model.provider);
    model
}

/// The harness-local name a fleet `provider` can have, if any.
pub fn local_alias(provider: &str) -> Option<&'static str> {
    ALIASES
        .iter()
        .find(|alias| alias.fleet == provider)
        .map(|alias| alias.local)
}

/// The provider name a harness selects fleet model `provider`/`id` under.
///
/// `listed` says whether the harness lists `id` under a given provider name, when its
/// model list is known. A fleet provider keeps its own name when the harness lists the
/// model there, and takes the local name only when the harness lists the model under the
/// local name alone. Without a list, `current`, the model the harness is seen running,
/// decides when it matches either name exactly, and otherwise the alias's own fallback.
pub fn native_provider<'a>(
    provider: &'a str,
    id: &str,
    listed: Option<&dyn Fn(&str) -> bool>,
    current: Option<(&str, &str)>,
) -> &'a str {
    let Some(alias) = ALIASES.iter().find(|alias| alias.fleet == provider) else {
        return provider;
    };
    let use_local = match listed {
        Some(listed) => !listed(alias.fleet) && listed(alias.local),
        None => match alias.without_inventory {
            Fallback::Local => current != Some((alias.fleet, id)),
            Fallback::Fleet => current == Some((alias.local, id)),
        },
    };
    if use_local {
        alias.local
    } else {
        provider
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn listing<'a>(rows: &'a [(&'a str, &'a str)], id: &'a str) -> impl Fn(&str) -> bool + 'a {
        move |provider| {
            rows.iter()
                .any(|&(listed, model)| listed == provider && model == id)
        }
    }

    #[test]
    fn provider_names_report_every_local_name_under_its_fleet_provider() {
        assert_eq!(fleet_provider("openai-codex"), "openai");
        assert_eq!(fleet_provider("google-platform"), "google");
        let mut provider = "google-platform".to_owned();
        normalize_provider(&mut provider);
        assert_eq!(provider, "google");
        let model = fleet_model(OpenModel {
            provider: "google-platform".into(),
            id: "gemini-fixture".into(),
        });
        assert_eq!(model.provider, "google");
        assert_eq!(model.id, "gemini-fixture");
    }

    #[test]
    fn provider_names_pass_anthropic_chatgpt_and_antigravity_names_through() {
        for provider in [
            "anthropic",
            "openai",
            "google",
            "google-antigravity",
            "deepseek",
        ] {
            assert_eq!(fleet_provider(provider), provider);
        }
        assert_eq!(local_alias("anthropic"), None);
        let rows = [
            ("anthropic", "claude-fixture"),
            ("openai", "gpt-fixture"),
            ("google", "antigravity-gemini-fixture"),
            ("google-platform", "gemini-fixture"),
        ];
        for (provider, id) in rows.iter().take(3) {
            let listed = listing(&rows, id);
            assert_eq!(
                native_provider(provider, id, Some(&listed), None),
                *provider
            );
        }
    }

    #[test]
    fn provider_names_select_google_platform_only_for_a_model_listed_there_alone() {
        let rows = [
            ("google", "antigravity-gemini-fixture"),
            ("google-platform", "gemini-fixture"),
            ("google", "shared"),
            ("google-platform", "shared"),
        ];
        let native = |id| native_provider("google", id, Some(&listing(&rows, id)), None);
        assert_eq!(native("gemini-fixture"), "google-platform");
        assert_eq!(native("antigravity-gemini-fixture"), "google");
        assert_eq!(native("shared"), "google");
        assert_eq!(native("missing"), "google");
    }

    #[test]
    fn provider_names_without_a_model_list_follow_each_aliases_fallback() {
        // A Gemini model stays on antigravity-auth's provider unless Pi is seen running
        // it under the API-key provider.
        assert_eq!(native_provider("google", "gemini", None, None), "google");
        assert_eq!(
            native_provider(
                "google",
                "gemini",
                None,
                Some(("google-platform", "gemini"))
            ),
            "google-platform"
        );
        assert_eq!(
            native_provider("google", "other", None, Some(("google-platform", "gemini"))),
            "google"
        );
        // A ChatGPT model takes the ChatGPT provider unless seen running under `openai`.
        assert_eq!(native_provider("openai", "a", None, None), "openai-codex");
        assert_eq!(
            native_provider("openai", "a", None, Some(("openai", "a"))),
            "openai"
        );
    }
}
