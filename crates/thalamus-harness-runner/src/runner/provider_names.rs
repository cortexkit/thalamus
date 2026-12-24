//! Provider names at the boundary between the fleet and a harness's own model registry.
//!
//! Routing and the catalog know a model only by its fleet provider. An auth plugin can
//! register some of those models inside a harness under a provider name of its own, so
//! the runner translates in both directions, the same way on every host: a harness-local
//! name becomes the fleet name before it reaches routing, a run record or a serves list,
//! and the harness selects the name registered by the sign-in that serves the model.

use crate::management::OpenModel;
use std::collections::BTreeMap;
use std::sync::RwLock;

/// The company gateways the vault knows. A gateway has a provider name of its own, which a
/// person picks a model under and routing chooses its account by, but it serves another
/// provider's models over that provider's API. What the catalog says about a model, its limits
/// and its cache rules are found under the provider it serves.
#[derive(Default)]
pub struct Gateways(RwLock<Option<BTreeMap<String, String>>>);

impl Gateways {
    /// Take the vault's present gateways, each with the provider whose models it serves.
    pub fn replace(&self, gateways: BTreeMap<String, String>) {
        *self.0.write().unwrap_or_else(|p| p.into_inner()) = Some(gateways);
    }

    /// Whether the vault has said yet which gateways there are.
    pub fn known(&self) -> bool {
        self.0.read().unwrap_or_else(|p| p.into_inner()).is_some()
    }

    /// The provider whose models `provider` serves: `provider` itself unless it is a gateway.
    pub fn served(&self, provider: &str) -> String {
        let gateways = self.0.read().unwrap_or_else(|p| p.into_inner());
        let served = gateways.as_ref().and_then(|known| known.get(provider));
        served.map_or(provider, String::as_str).to_owned()
    }
}

/// A harness-local provider name for models the fleet knows under another provider.
pub struct Alias {
    /// The provider routing and the catalog know the models by.
    pub fleet: &'static str,
    /// The provider the auth plugin registers the models under inside the harness.
    pub local: &'static str,
}

/// claustrum-auth's provider for the Gemini API used with an API key, on OpenCode 2 and Pi.
pub const GOOGLE_PLATFORM: &str = "google-platform";

/// OpenAI and Anthropic API-key providers use the same names in the host and in routing.
pub const OPENAI_PLATFORM: &str = "openai-platform";
pub const ANTHROPIC_PLATFORM: &str = "anthropic-platform";

// Routing separates Google's paid and subscription models by ID. The sign-in plugin
// mirrors the stock Gemini catalog without removing the originals. Neither a duplicate
// nor a missing inventory entry lets a model switch to the other sign-in.
fn google_provider(id: &str) -> &'static str {
    if id.starts_with("antigravity-") {
        "google"
    } else {
        GOOGLE_PLATFORM
    }
}

/// Keep only models the named sign-in can serve before merging provider lists.
pub fn serves_native_model(provider: &str, id: &str) -> bool {
    match provider {
        "google" | GOOGLE_PLATFORM => provider == google_provider(id),
        _ => true,
    }
}

/// Every harness-local provider name the runner translates.
pub const ALIASES: &[Alias] = &[
    // openai-auth registers ChatGPT-login models on Pi as `openai-codex`; Pi's own `openai`
    // provider is the OpenAI API. Without a model list, the ChatGPT login is the likely
    // way a fleet `openai` model runs on Pi.
    Alias {
        fleet: "openai",
        local: "openai-codex",
    },
    // claustrum-auth registers the Gemini API's models, used with an API key, as
    // `google-platform` on OpenCode 2 and Pi.
    Alias {
        fleet: "google",
        local: GOOGLE_PLATFORM,
    },
    // Pi's own names. OpenCode 2 lists both providers under their fleet names.
    Alias {
        fleet: "fireworks-ai",
        local: "fireworks",
    },
    Alias {
        fleet: "kimi-code-plan-global",
        local: "kimi-coding",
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

/// Fleet model `model` under the provider name a harness selects it by, as far as its id
/// alone tells: which of the two Google sign-ins serves it. Every other name depends on
/// the harness's model list ([`native_provider`]) and stays as it is.
pub fn native_by_id(mut model: OpenModel) -> OpenModel {
    if model.provider == "google" {
        model.provider = google_provider(&model.id).to_owned();
    }
    model
}

/// The provider name a harness selects fleet model `provider`/`id` under.
///
/// `listed` says whether the harness lists `id` under a given provider name, when its
/// model list is known. Google's model ID determines its sign-in. For ChatGPT, prefer
/// the fleet name if listed or, without an inventory, if the harness is using it now.
pub fn native_provider<'a>(
    provider: &'a str,
    id: &str,
    listed: Option<&dyn Fn(&str) -> bool>,
    current: Option<(&str, &str)>,
) -> &'a str {
    let Some(alias) = ALIASES.iter().find(|alias| alias.fleet == provider) else {
        return provider;
    };
    if alias.local == GOOGLE_PLATFORM {
        return google_provider(id);
    }
    let use_local = match listed {
        Some(listed) => !listed(alias.fleet) && listed(alias.local),
        None => current != Some((alias.fleet, id)),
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
    fn provider_names_select_the_google_sign_in_that_serves_the_model() {
        let rows = [
            ("google", "antigravity-gemini-fixture"),
            ("google-platform", "gemini-fixture"),
            ("google", "gemini-2.5-flash-lite"),
            ("google-platform", "gemini-2.5-flash-lite"),
            ("google-platform", "antigravity-gemini-fixture"),
        ];
        let native = |id| native_provider("google", id, Some(&listing(&rows, id)), None);
        assert_eq!(native("gemini-fixture"), "google-platform");
        assert_eq!(native("antigravity-gemini-fixture"), "google");
        assert_eq!(native("gemini-2.5-flash-lite"), "google-platform");
        assert_eq!(native("missing"), "google-platform");
    }

    #[test]
    fn provider_names_without_a_model_list_keep_the_google_sign_ins_separate() {
        for (provider, id, native) in [
            ("google", "gemini-2.5-flash-lite", "google-platform"),
            ("google", "antigravity-a", "google"),
            ("google-platform", "gemini", "google-platform"),
            ("openai", "a", "openai"),
        ] {
            let model = native_by_id(OpenModel {
                provider: provider.into(),
                id: id.into(),
            });
            assert_eq!((model.provider.as_str(), model.id.as_str()), (native, id));
        }
        assert_eq!(
            native_provider("google", "gemini", None, None),
            "google-platform"
        );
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
            native_provider(
                "google",
                "antigravity-a",
                None,
                Some(("google-platform", "antigravity-a"))
            ),
            "google"
        );
        // Pi names two API-key providers otherwise. A harness that lists the fleet name uses it.
        for (fleet, local) in [
            ("fireworks-ai", "fireworks"),
            ("kimi-code-plan-global", "kimi-coding"),
        ] {
            assert_eq!(fleet_provider(local), fleet);
            for listed in [fleet, local] {
                let rows = [(listed, "a")];
                let listed_by = listing(&rows, "a");
                assert_eq!(native_provider(fleet, "a", Some(&listed_by), None), listed);
            }
        }
        // A ChatGPT model takes the ChatGPT provider unless seen running under `openai`.
        assert_eq!(native_provider("openai", "a", None, None), "openai-codex");
        assert_eq!(
            native_provider("openai", "a", None, Some(("openai", "a"))),
            "openai"
        );
    }
}
