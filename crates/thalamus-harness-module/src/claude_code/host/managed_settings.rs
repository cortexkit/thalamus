//! Managed policy is loaded even with `--setting-sources ""` in Claude Code 2.1.318.
//! Refuse settings that would bypass the gateway or disable the host's tools and hooks.

use serde_json::Value;
use std::path::Path;

pub(super) fn platform_path() -> &'static Path {
    #[cfg(target_os = "macos")]
    let path = "/Library/Application Support/ClaudeCode/managed-settings.json";
    #[cfg(target_os = "windows")]
    let path = r"C:\Program Files\ClaudeCode\managed-settings.json";
    #[cfg(not(any(target_os = "macos", target_os = "windows")))]
    let path = "/etc/claude-code/managed-settings.json";
    Path::new(path)
}

pub(super) fn check(path: &Path) -> Result<(), String> {
    let bytes = match std::fs::read(path) {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(format!("managed-settings.json unreadable: {error}")),
    };
    let value: Value = serde_json::from_slice(&bytes)
        .map_err(|error| format!("managed-settings.json malformed: {error}"))?;
    let object = value
        .as_object()
        .ok_or("managed-settings.json malformed: expected an object")?;
    for key in ["ANTHROPIC_BASE_URL", "ANTHROPIC_API_KEY"] {
        if value.get("env").and_then(|env| env.get(key)).is_some() {
            return Err(format!("managed setting env.{key}"));
        }
    }
    if value.get("disableAllHooks") == Some(&Value::Bool(true)) {
        return Err("managed setting disableAllHooks".into());
    }
    for key in ["forceLoginMethod", "forceLoginOrgUUID", "allowedProviders"] {
        if object.contains_key(key) {
            return Err(format!("managed setting {key}"));
        }
    }
    if let Some(denials) = value.pointer("/permissions/deny").and_then(Value::as_array) {
        for denial in denials.iter().filter_map(Value::as_str) {
            if matches_server(denial.as_bytes(), b"mcp__thalamus", false)
                || matches_server(denial.as_bytes(), b"mcp__thalamus__", true)
            {
                return Err(format!("managed setting permissions.deny: {denial}"));
            }
        }
    }
    Ok(())
}

// For a tool prefix, any suffix is a possible plan tool. A wildcard denial that can
// reach that prefix must therefore be refused even before the plan is known.
fn matches_server(pattern: &[u8], name: &[u8], tool_prefix: bool) -> bool {
    if name.is_empty() && tool_prefix {
        return true;
    }
    match pattern.split_first() {
        None => name.is_empty(),
        Some((b'*', rest)) => {
            matches_server(rest, name, tool_prefix)
                || (!name.is_empty() && matches_server(pattern, &name[1..], tool_prefix))
        }
        Some((first, rest)) => {
            name.first() == Some(first) && matches_server(rest, &name[1..], tool_prefix)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn managed_settings_refuses_each_interfering_setting() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("managed-settings.json");
        for (value, setting) in [
            (
                json!({"env":{"ANTHROPIC_BASE_URL":"https://company"}}),
                "env.ANTHROPIC_BASE_URL",
            ),
            (
                json!({"env":{"ANTHROPIC_API_KEY":"company"}}),
                "env.ANTHROPIC_API_KEY",
            ),
            (json!({"disableAllHooks":true}), "disableAllHooks"),
            (json!({"forceLoginMethod":"gateway"}), "forceLoginMethod"),
            (json!({"forceLoginOrgUUID":"org"}), "forceLoginOrgUUID"),
            (
                json!({"allowedProviders":["customEndpoint"]}),
                "allowedProviders",
            ),
        ] {
            std::fs::write(&path, value.to_string()).unwrap();
            assert!(check(&path).unwrap_err().contains(setting));
        }
        for denial in [
            "mcp__*",
            "mcp__thalamus",
            "mcp__thalamus__echo",
            "mcp__tha*",
        ] {
            std::fs::write(&path, json!({"permissions":{"deny":[denial]}}).to_string()).unwrap();
            assert!(check(&path).unwrap_err().contains(denial));
        }
    }

    #[test]
    fn managed_settings_missing_allowed_malformed_unreadable_and_reread() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("managed-settings.json");
        assert!(check(&path).is_ok());
        std::fs::write(&path, "{").unwrap();
        assert!(check(&path).unwrap_err().contains("malformed"));
        std::fs::write(&path, "[]").unwrap();
        assert!(check(&path).unwrap_err().contains("malformed"));
        std::fs::write(
            &path,
            json!({
                "env":{"ANTHROPIC_AUTH_TOKEN":"company"}, "apiKeyHelper":"helper",
                "disableAllHooks":false, "permissions":{"deny":["mcp__other", "Read"]}
            })
            .to_string(),
        )
        .unwrap();
        assert!(check(&path).is_ok());
        assert!(check(dir.path()).unwrap_err().contains("unreadable"));
    }
}
