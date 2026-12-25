//! Pi's model registry at the boundary with fleet requests. The provider names it
//! translates are [`super::provider_names`]'s, shared with OpenCode 2.

use super::provider_names;
use serde_json::Value;

pub use provider_names::{fleet_model, fleet_provider, normalize_provider};

/// Whether a fleet `provider` can run under another name in Pi, so selecting one of its
/// models needs Pi's inventory.
pub fn has_native_alias(provider: &str) -> bool {
    provider_names::local_alias(provider).is_some()
}

fn find<'a>(inventory: &'a [Value], provider: &str, id: &str) -> Option<&'a Value> {
    inventory
        .iter()
        .find(|row| row["provider"] == provider && row["id"] == id)
}

/// The provider name Pi selects fleet model `provider`/`id` under, decided by Pi's
/// `get_available_models` inventory when it was read, as
/// [`provider_names::native_provider`] says.
pub fn native_provider<'a>(
    provider: &'a str,
    id: &str,
    inventory: Option<&[Value]>,
    current: Option<(&str, &str)>,
) -> &'a str {
    match inventory {
        Some(models) => {
            let listed = |name: &str| find(models, name, id).is_some();
            provider_names::native_provider(provider, id, Some(&listed), current)
        }
        None => provider_names::native_provider(provider, id, None, current),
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
    use crate::management::OpenModel;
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

    #[test]
    fn pi_model_selects_google_platform_even_when_stock_google_lists_the_model() {
        let inventory = [
            json!({"provider": "google", "id": "antigravity-gemini", "api": "google-gemini-cli"}),
            json!({"provider": "google-platform", "id": "gemini", "api": "google-generative-ai"}),
            json!({"provider": "google", "id": "shared", "api": "google-gemini-cli"}),
            json!({"provider": "google-platform", "id": "shared", "api": "google-generative-ai"}),
        ];
        assert_eq!(
            available(&inventory, "google", "gemini").unwrap()["provider"],
            "google-platform"
        );
        assert_eq!(
            available(&inventory, "google", "antigravity-gemini").unwrap()["provider"],
            "google"
        );
        assert_eq!(
            available(&inventory, "google", "shared").unwrap()["provider"],
            "google-platform"
        );
        assert!(available(&inventory, "google", "missing").is_none());
        assert!(available(&inventory[..1], "google", "gemini").is_none());
        assert!(available(&inventory[2..3], "google", "shared").is_none());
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
        assert_eq!(fleet_provider("google-platform"), "google");
    }
}
