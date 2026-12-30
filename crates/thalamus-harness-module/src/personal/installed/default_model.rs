//! The model that a new chat in a person's app gets, as Setup writes it down for nightly work
//! that ran on the chat's model until now. Without a clear answer there is none: a guess could
//! name a model that costs the person money.
use super::super::profiles::App;
use crate::runner::person_store::OpenCodeStore;
use serde_json::{json, Value};
use std::{fs, path::Path};

pub(super) fn of(app: App, config_dir: &Path, store: Option<&Path>) -> Option<Value> {
    let (provider, model) = match app {
        App::Opencode2 => {
            // OpenCode lets the second file win over the first.
            let set = ["opencode.jsonc", "opencode.json"]
                .iter()
                .find_map(|name| selection(&settings(&config_dir.join(name))?["model"]));
            set.or_else(|| OpenCodeStore::open(store?).ok()?.newest_model().ok()?)?
        }
        App::Pi => {
            let settings = settings(&config_dir.join("settings.json"))?;
            (
                settings["defaultProvider"].as_str()?.to_owned(),
                settings["defaultModel"].as_str()?.to_owned(),
            )
        }
    };
    (!provider.is_empty() && !model.is_empty())
        .then(|| json!({ "provider": provider, "model": model }))
}

pub(super) fn settings(file: &Path) -> Option<Value> {
    let text = fs::read_to_string(file).ok()?;
    let text = subc_jsonc::jsonc_to_json(text.trim_start_matches('\u{feff}')).ok()?;
    serde_json::from_str(&text).ok()
}

/// OpenCode's two forms: `provider/model#variant`, and the same as an object.
fn selection(set: &Value) -> Option<(String, String)> {
    if let Some(short) = set.as_str() {
        let (provider, rest) = short.split_once('/')?;
        let model = rest.split('#').next()?;
        return Some((provider.into(), model.into()));
    }
    Some((
        set["providerID"].as_str()?.into(),
        set["model"].as_str()?.into(),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn found(app: App, file: &str, text: &str) -> Option<Value> {
        let config = tempfile::tempdir().unwrap();
        fs::write(config.path().join(file), text).unwrap();
        of(app, config.path(), None)
    }

    #[test]
    fn the_configured_model_is_named_without_its_variant() {
        let named = |provider: &str, model: &str| Some(json!({"provider":provider,"model":model}));
        for (text, expected) in [
            (
                r#"{"model":"anthropic/claude-opus-5-6#high"} // mine"#,
                named("anthropic", "claude-opus-5-6"),
            ),
            (
                r#"{"model":"router/vendor/some-model"}"#,
                named("router", "vendor/some-model"),
            ),
            (
                r#"{"model":{"providerID":"openai","model":"gpt-6.3","variant":"low"}}"#,
                named("openai", "gpt-6.3"),
            ),
            (r#"{"model":"nonsense"}"#, None),
            (r#"{"model":"/none"}"#, None),
            (r#"{}"#, None),
            ("not json", None),
        ] {
            assert_eq!(
                found(App::Opencode2, "opencode.jsonc", text),
                expected,
                "{text}"
            );
        }
        assert_eq!(
            found(
                App::Pi,
                "settings.json",
                r#"{"defaultProvider":"anthropic","defaultModel":"claude-opus-5-6","defaultThinkingLevel":"high"}"#
            ),
            named("anthropic", "claude-opus-5-6")
        );
        // Pi keeps the two apart, and one alone names no model.
        assert_eq!(
            found(
                App::Pi,
                "settings.json",
                r#"{"defaultModel":"claude-opus-5-6"}"#
            ),
            None
        );
    }
}
