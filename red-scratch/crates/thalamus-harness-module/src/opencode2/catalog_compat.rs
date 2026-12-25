//! OpenCode can learn new model IDs from a catalog before its sign-in plugin
//! understands their effort settings. The Anthropic subscription uses this
//! plugin, while API-key requests use a separate provider.
use super::{launcher, Client, Value};
use crate::claude_code::EFFORT_56_MODELS;
use cortexkit_role_llm_runner::serves::{ServesEntry, ServesModels};
use std::path::Path;

fn compatible(manifest: &Value) -> bool {
    if manifest["name"] != "@cortexkit/opencode-anthropic-auth" {
        return false;
    }
    let mut fields = manifest["version"].as_str().unwrap_or_default().split('.');
    let mut number = || fields.next()?.parse::<u32>().ok();
    matches!((number(), number(), number()), (Some(major), Some(minor), Some(_)) if (major,minor) >= (2,27))
        && fields.next().is_none()
}

fn loaded(settings: &Value, plugins: &Value) -> bool {
    plugins["data"]
        .as_array()
        .into_iter()
        .flatten()
        .any(|entry| {
            if entry["state"]["status"] != "active" {
                return false;
            }
            let Some(path) = entry["source"]["path"].as_str().map(Path::new) else {
                return false;
            };
            if !launcher::file_uri(path).is_ok_and(|uri| {
                settings["plugin"]
                    .as_array()
                    .is_some_and(|paths| paths.iter().any(|p| *p == uri))
            }) {
                return false;
            }
            std::fs::read(path.join("package.json"))
                .ok()
                .and_then(|bytes| serde_json::from_slice(&bytes).ok())
                .as_ref()
                .is_some_and(compatible)
        })
}

fn needs_check(entry: &ServesEntry) -> bool {
    entry.provider == "anthropic"
        && matches!(&entry.models,ServesModels::List(models) if models.iter().any(|id| EFFORT_56_MODELS.contains(&id.as_str())))
}

fn omit_unsupported(list: &mut Vec<ServesEntry>) {
    list.retain_mut(|entry| {
        if entry.provider == "anthropic" {
            if let ServesModels::List(ids) = &mut entry.models {
                ids.retain(|id| !EFFORT_56_MODELS.contains(&id.as_str()));
                return !ids.is_empty();
            }
        }
        true
    });
}

pub(super) async fn check(
    list: &mut Vec<ServesEntry>,
    client: &Client,
    directory: &str,
    settings: &Value,
) {
    if list.iter().any(needs_check) && !supported(client, directory, settings).await {
        omit_unsupported(list);
    }
}

/// A configured replacement can still be in its trial. Use the actual
/// server's plugin listing and launch file, not the next deployment.
async fn supported(client: &Client, directory: &str, settings: &Value) -> bool {
    client
        .plugins(directory)
        .await
        .is_ok_and(|plugins| loaded(settings, &plugins))
}

fn row_needs_check(row: &Value) -> bool {
    row["providerID"] == "anthropic"
        && [&row["id"], &row["modelID"]]
            .into_iter()
            .filter_map(Value::as_str)
            .any(|id| EFFORT_56_MODELS.contains(&id))
}

/// [`check`] for the server's own model rows, which decide whether a plan is accepted.
pub(super) async fn check_rows(
    rows: &mut Vec<Value>,
    client: &Client,
    directory: &str,
    settings: &Value,
) {
    if rows.iter().any(row_needs_check) && !supported(client, directory, settings).await {
        rows.retain(|row| !row_needs_check(row));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn the_active_subscription_plugin_must_understand_56() {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().canonicalize().unwrap();
        let settings = json!({"plugin":[launcher::file_uri(&path).unwrap()]});
        let inventory =
            |state: &str| json!({"data":[{"source":{"path":path},"state":{"status":state}}]});
        for (v, ok) in [
            ("2.26.2", false),
            ("2.27.0", true),
            ("2.28.1", true),
            ("2.27.0-dev", false),
        ] {
            std::fs::write(
                path.join("package.json"),
                json!({"name":"@cortexkit/opencode-anthropic-auth","version":v}).to_string(),
            )
            .unwrap();
            assert_eq!(loaded(&settings, &inventory("active")), ok);
            assert!(!loaded(&settings, &inventory("failed")));
            assert!(!loaded(&json!({"plugin":[]}), &inventory("active")));
        }
    }

    #[test]
    fn older_plugins_do_not_hide_the_paid_provider_or_earlier_models() {
        let mut list:Vec<ServesEntry>=serde_json::from_value(json!([
            {"provider":"anthropic","models":["claude-opus-5-5","claude-opus-5-6","claude-sonnet-5-6"]},
            {"provider":"anthropic-platform","models":["claude-opus-5-6"]}
        ])).unwrap();
        assert!(needs_check(&list[0]));
        assert!(!needs_check(&list[1]));
        omit_unsupported(&mut list);
        assert_eq!(
            serde_json::to_value(list).unwrap(),
            json!([
                {"provider":"anthropic","models":["claude-opus-5-5"]},
                {"provider":"anthropic-platform","models":["claude-opus-5-6"]}
            ])
        );
    }
}
