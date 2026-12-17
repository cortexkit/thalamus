//! Provider names at the boundary between fleet requests and Pi's model registry.

use crate::management::OpenModel;
use serde_json::Value;

const CHATGPT: (&str, &str) = ("openai", "openai-codex");

pub fn fleet_provider(provider: &str) -> &str {
    if provider == CHATGPT.1 {
        CHATGPT.0
    } else {
        provider
    }
}

pub(super) fn normalize_provider(provider: &mut String) {
    let fleet = fleet_provider(provider);
    if fleet != provider.as_str() {
        *provider = fleet.to_owned();
    }
}

pub fn fleet_model(mut model: OpenModel) -> OpenModel {
    normalize_provider(&mut model.provider);
    model
}

pub fn has_native_alias(provider: &str) -> bool {
    provider == CHATGPT.0
}

fn find<'a>(inventory: &'a [Value], provider: &str, id: &str) -> Option<&'a Value> {
    inventory
        .iter()
        .find(|row| row["provider"] == provider && row["id"] == id)
}

/// A fleet provider keeps its own name when Pi lists the requested ID there. Only
/// ChatGPT's provider has an alternate name. Without an inventory, an observed exact
/// match still wins over the alias.
pub fn native_provider<'a>(
    provider: &'a str,
    id: &str,
    inventory: Option<&[Value]>,
    current: Option<(&str, &str)>,
) -> &'a str {
    if !has_native_alias(provider) {
        return provider;
    }
    let use_alias = match inventory {
        Some(models) => {
            find(models, provider, id).is_none() && find(models, CHATGPT.1, id).is_some()
        }
        None => current != Some((provider, id)),
    };
    if use_alias {
        CHATGPT.1
    } else {
        provider
    }
}

pub fn available<'a>(inventory: &'a [Value], provider: &str, id: &str) -> Option<&'a Value> {
    find(
        inventory,
        native_provider(provider, id, Some(inventory), None),
        id,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn pi_model_prefers_an_exact_provider_before_using_the_chatgpt_alias() {
        let inventory = [
            json!({"provider": "openai-codex", "id": "shared", "api": "openai-codex-responses"}),
            json!({"provider": "openai", "id": "shared", "api": "openai-responses"}),
            json!({"provider": "openai-codex", "id": "chatgpt", "api": "openai-codex-responses"}),
        ];
        assert_eq!(
            available(&inventory, "openai", "shared").unwrap()["api"],
            "openai-responses"
        );
        assert_eq!(
            available(&inventory, "openai", "chatgpt").unwrap()["provider"],
            "openai-codex"
        );
        assert!(available(&inventory, "openai", "missing").is_none());
        assert_eq!(
            native_provider("openai", "missing", Some(&inventory), None),
            "openai"
        );
    }

    #[test]
    fn pi_model_uses_the_static_alias_only_without_an_inventory_or_exact_observation() {
        assert_eq!(native_provider("openai", "a", None, None), "openai-codex");
        assert_eq!(
            native_provider("openai", "a", None, Some(("openai", "a"))),
            "openai"
        );
        assert_eq!(
            native_provider("openai", "b", None, Some(("openai", "a"))),
            "openai-codex"
        );
    }

    #[test]
    fn pi_model_reports_the_fleet_provider_and_leaves_anthropic_untouched() {
        assert_eq!(fleet_provider("openai-codex"), "openai");
        for provider in ["anthropic", "google", "openai"] {
            assert_eq!(fleet_provider(provider), provider);
        }
        let model = OpenModel {
            provider: "anthropic".into(),
            id: "claude-fixture".into(),
        };
        assert_eq!(fleet_model(model.clone()), model);
        assert_eq!(
            native_provider(&model.provider, &model.id, None, None),
            "anthropic"
        );
    }
}
