//! OpenCode can learn new model IDs from a catalog before its sign-in plugin
//! understands how to ask them. The Anthropic subscription uses this plugin, while
//! API-key requests use a separate provider.
use super::{launcher, Client, Value};
use cortexkit_role_llm_runner::serves::{ServesEntry, ServesModels};
use std::{collections::BTreeSet, path::Path};
use thalamus_harness_opencode::http::ClientError;

/// Which Claude models the sign-in plugin of the running server can ask.
#[derive(Debug, PartialEq)]
enum Knows {
    /// The ones its package names in `models.json`.
    Listed(BTreeSet<String>),
    /// A version without that file. The newest models it can have rules for are the 5.6 ones.
    Through56,
    /// An older version, or none that is loaded.
    Before56,
}

impl Knows {
    fn model(&self, id: &str) -> bool {
        match self {
            Self::Listed(models) => models.contains(id) || models.contains(undated(id)),
            Self::Through56 => version(id) <= vec![5, 6],
            Self::Before56 => version(id) < vec![5, 6],
        }
    }

    /// What the plugin package in `folder` knows; `None` when it is another plugin.
    fn read(folder: &Path) -> Option<Self> {
        let file = |name: &str| -> Option<Value> {
            serde_json::from_slice(&std::fs::read(folder.join(name)).ok()?).ok()
        };
        let manifest = file("package.json")?;
        if manifest["name"] != "@cortexkit/opencode-anthropic-auth" {
            return None;
        }
        let listed = file("models.json")
            .filter(|models| models["format"] == "anthropic-auth-models/v1")
            .and_then(|models| serde_json::from_value(models["models"].clone()).ok());
        if let Some(models) = listed {
            return Some(Self::Listed(models));
        }
        let mut fields = manifest["version"].as_str().unwrap_or_default().split('.');
        let mut number = || fields.next()?.parse::<u32>().ok();
        let through_56 = matches!((number(), number(), number()), (Some(major), Some(minor), Some(_)) if (major, minor) >= (2, 27))
            && fields.next().is_none();
        Some(if through_56 {
            Self::Through56
        } else {
            Self::Before56
        })
    }
}

/// `id` without a date at its end: `claude-haiku-4-5` for `claude-haiku-4-5-20251001`.
fn undated(id: &str) -> &str {
    match id.rsplit_once('-') {
        Some((name, date)) if date.len() == 8 && date.bytes().all(|b| b.is_ascii_digit()) => name,
        _ => id,
    }
}

/// The version in a Claude model's id: `[5, 6]` for `claude-opus-5-6`, `[6]` for `claude-opus-6`.
fn version(id: &str) -> Vec<u32> {
    undated(id)
        .split('-')
        .filter_map(|part| part.parse().ok())
        .collect()
}

/// What the plugin that a server started with `settings` has loaded, by its listing
/// `plugins`, knows.
fn loaded(settings: &Value, plugins: &Value) -> Knows {
    plugins["data"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|entry| entry["state"]["status"] == "active")
        .filter_map(|entry| entry["source"]["path"].as_str().map(Path::new))
        .filter(|path| {
            launcher::file_uri(path).is_ok_and(|uri| {
                settings["plugin"]
                    .as_array()
                    .is_some_and(|paths| paths.iter().any(|p| *p == uri))
            })
        })
        .find_map(Knows::read)
        .unwrap_or(Knows::Before56)
}

fn omit_unknown(list: &mut Vec<ServesEntry>, knows: &Knows) {
    list.retain_mut(|entry| {
        if entry.provider == "anthropic" {
            if let ServesModels::List(ids) = &mut entry.models {
                ids.retain(|id| knows.model(id));
                return !ids.is_empty();
            }
        }
        true
    });
}

/// Whether only the loaded sign-in plugin can tell that the subscription's model `id` can be
/// asked. Every version of it knows the numbered models up to 5.5.
pub(super) fn needs_plugin(provider: &str, id: &str) -> bool {
    let numbered = undated(id).ends_with(|last: char| last.is_ascii_digit());
    provider == "anthropic" && !(numbered && Knows::Before56.model(id))
}

/// Leave out what the plugin can't ask yet. The plugin is asked for only when `list` has a
/// model of which that isn't clear without it.
pub(super) async fn check(
    list: &mut Vec<ServesEntry>,
    client: &Client,
    directory: &str,
    settings: &Value,
) -> Result<(), ClientError> {
    let unclear = list.iter().any(|entry| match &entry.models {
        ServesModels::List(ids) => ids.iter().any(|id| needs_plugin(&entry.provider, id)),
        _ => false,
    });
    if unclear {
        omit_unknown(list, &running(client, directory, settings).await?);
    }
    Ok(())
}

/// A configured replacement can still be in its trial. Use the actual
/// server's plugin listing and launch file, not the next deployment.
async fn running(client: &Client, directory: &str, settings: &Value) -> Result<Knows, ClientError> {
    Ok(loaded(settings, &client.plugins(directory).await?))
}

/// [`check`] for the server's own model rows, which decide whether a plan is accepted. While
/// the plugin can't be asked, the rows that depend on it are left out and the answer is `false`:
/// nothing is known of those models, and all others can be used.
pub(super) async fn check_rows(
    rows: &mut Vec<Value>,
    client: &Client,
    directory: &str,
    settings: &Value,
) -> bool {
    let provider = |row: &Value| row["providerID"].as_str().unwrap_or_default().to_owned();
    let unclear = |row: &Value| ids_of(row).any(|id| needs_plugin(&provider(row), id));
    if !rows.iter().any(unclear) {
        return true;
    }
    match running(client, directory, settings).await {
        Ok(knows) => {
            omit_unknown_rows(rows, &knows);
            true
        }
        Err(error) => {
            tracing::warn!(target: "opencode2", %directory, %error,
                "the server's plugins couldn't be listed, so the newest Claude models are unknown for now");
            rows.retain(|row| !unclear(row));
            false
        }
    }
}

fn ids_of(row: &Value) -> impl Iterator<Item = &str> {
    [&row["id"], &row["modelID"]]
        .into_iter()
        .filter_map(Value::as_str)
}

fn omit_unknown_rows(rows: &mut Vec<Value>, knows: &Knows) {
    rows.retain(|row| row["providerID"] != "anthropic" || ids_of(row).all(|id| knows.model(id)));
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn package(version: &str, models: Option<Value>) -> tempfile::TempDir {
        let folder = tempfile::tempdir().unwrap();
        let manifest = json!({"name": "@cortexkit/opencode-anthropic-auth", "version": version});
        std::fs::write(folder.path().join("package.json"), manifest.to_string()).unwrap();
        if let Some(models) = models {
            std::fs::write(folder.path().join("models.json"), models.to_string()).unwrap();
        }
        folder
    }

    #[test]
    fn only_the_plugin_that_the_server_has_loaded_counts() {
        for (version, knows) in [
            ("2.26.2", Knows::Before56),
            ("2.27.0", Knows::Through56),
            ("2.28.1", Knows::Through56),
            ("2.27.0-dev", Knows::Before56),
        ] {
            let folder = package(version, None);
            let path = folder.path().canonicalize().unwrap();
            let settings = json!({"plugin": [launcher::file_uri(&path).unwrap()]});
            let inventory = |state: &str| json!({"data": [{"source": {"path": path}, "state": {"status": state}}]});
            assert_eq!(loaded(&settings, &inventory("active")), knows, "{version}");
            assert_eq!(loaded(&settings, &inventory("failed")), Knows::Before56);
            let other = json!({"plugin": []});
            assert_eq!(loaded(&other, &inventory("active")), Knows::Before56);
        }
    }

    /// The package can name its models. A Claude model that came out later needs request
    /// rules which only a newer plugin has, so it isn't offered until then.
    #[test]
    fn a_plugin_that_names_its_models_is_offered_no_newer_one() {
        let models = json!({"format": "anthropic-auth-models/v1",
            "models": ["claude-haiku-4-5", "claude-opus-5", "claude-opus-5-6"]});
        let knows = Knows::read(package("2.32.0", Some(models)).path()).unwrap();
        for (id, known) in [
            ("claude-opus-5-6", true),
            ("claude-haiku-4-5-20251001", true),
            ("claude-opus-5-7", false),
            ("claude-opus-5-7-20270101", false),
            ("claude-opus-5-fast", false),
        ] {
            assert_eq!(knows.model(id), known, "{id}");
        }
        let mut rows = vec![
            json!({"providerID": "anthropic", "id": "claude-opus-5-6"}),
            json!({"providerID": "anthropic", "id": "claude-opus-5-7"}),
            json!({"providerID": "anthropic", "id": "opus", "modelID": "claude-opus-5-7"}),
            json!({"providerID": "anthropic-platform", "id": "claude-opus-5-7"}),
        ];
        omit_unknown_rows(&mut rows, &knows);
        let left: Vec<_> = rows.iter().map(|row| &row["providerID"]).collect();
        assert_eq!(left, ["anthropic", "anthropic-platform"]);
        // A file of another form is as good as none.
        let other = package("2.32.0", Some(json!({"format": "v9", "models": []})));
        assert_eq!(Knows::read(other.path()), Some(Knows::Through56));
        for (id, known) in [
            ("claude-opus-5-6", true),
            ("claude-opus-5", true),
            ("claude-haiku-4-5-20251001", true),
            ("claude-3-5-sonnet-20241022", true),
            ("claude-opus-5-7", false),
            ("claude-sonnet-6", false),
        ] {
            assert_eq!(Knows::Through56.model(id), known, "{id}");
        }
    }

    #[test]
    fn older_plugins_do_not_hide_the_paid_provider_or_earlier_models() {
        let mut list: Vec<ServesEntry> = serde_json::from_value(json!([
            {"provider":"anthropic","models":["claude-opus-5-5","claude-opus-5-6","claude-sonnet-5-6"]},
            {"provider":"anthropic-platform","models":["claude-opus-5-6"]}
        ]))
        .unwrap();
        assert!(!Knows::Before56.model("claude-opus-5-7"));
        omit_unknown(&mut list, &Knows::Before56);
        assert_eq!(
            serde_json::to_value(list).unwrap(),
            json!([
                {"provider":"anthropic","models":["claude-opus-5-5"]},
                {"provider":"anthropic-platform","models":["claude-opus-5-6"]}
            ])
        );
    }
}
